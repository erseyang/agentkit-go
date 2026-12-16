// Package runner 实现扁平 ReAct 运行用例：流式推理、工具并发调度与共享预算。
//
// M2 计划在此基础上增加：延迟工具结果、wait_for_approvals、挂起快照。
package runner

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"iter"
	"maps"
	"slices"
	"strings"
	"sync"
	"time"

	"go.qbxhub.com/agentkit-go/domain/capability"
	"go.qbxhub.com/agentkit-go/domain/conversation"
	"go.qbxhub.com/agentkit-go/domain/run"
	"go.qbxhub.com/agentkit-go/internal/schema"
	"go.qbxhub.com/agentkit-go/port"
)

const (
	defaultMaxParallelTools  = 8
	defaultMaxRepeatedErrors = 3
)

// Config 是 Runner 的静态配置（Agent 单例持有，无状态、可并发复用）。
type Config struct {
	Name              string
	SystemPrompt      string
	Model             string
	LLM               port.LLM
	Tools             []capability.Tool
	Budget            run.Budget
	Policy            port.PolicyEngine // 可选
	Observer          port.Observer     // 可选
	MaxParallelTools  int               // 默认 8
	MaxRepeatedErrors int               // 同名同参数连续出错达到该次数后熔断，默认 3
}

// Request 是单次运行请求。
type Request struct {
	RunID          string
	Messages       []conversation.Message // 历史 + 本轮输入（不含 SystemPrompt）
	Principal      run.Principal
	ResponseFormat *port.ResponseFormat
	// Budget 为调用树共享预算；为空时按 Config.Budget 新建。子 Agent 传入父预算。
	Budget *run.CallBudget
}

// Runner 是无状态的 ReAct 执行器。
type Runner struct {
	cfg        Config
	tools      map[string]capability.Tool
	validators map[string]*schema.Validator // 工具参数校验器，New 时预编译
}

// New 校验配置并创建 Runner。
func New(cfg Config) (*Runner, error) {
	if cfg.LLM == nil {
		return nil, errors.New("runner: LLM is required")
	}
	if cfg.MaxParallelTools <= 0 {
		cfg.MaxParallelTools = defaultMaxParallelTools
	}
	if cfg.MaxRepeatedErrors <= 0 {
		cfg.MaxRepeatedErrors = defaultMaxRepeatedErrors
	}
	tools := make(map[string]capability.Tool, len(cfg.Tools))
	validators := make(map[string]*schema.Validator, len(cfg.Tools))
	for _, t := range cfg.Tools {
		spec := t.Spec()
		if spec.Name == "" {
			return nil, errors.New("runner: tool name is empty")
		}
		if _, dup := tools[spec.Name]; dup {
			return nil, fmt.Errorf("runner: duplicate tool %q", spec.Name)
		}
		v, err := schema.Compile(spec.Parameters)
		if err != nil {
			return nil, fmt.Errorf("runner: tool %q: %w", spec.Name, err)
		}
		tools[spec.Name] = t
		validators[spec.Name] = v
	}
	return &Runner{cfg: cfg, tools: tools, validators: validators}, nil
}

// Config 返回配置副本。
func (r *Runner) Config() Config { return r.cfg }

// Stream 执行一次运行并以 iter.Seq2 推送领域事件。
//
// 消费端中途 break 时，底层模型连接与全部工具协程都会被取消并等待退出。
// 运行失败时最后一个事件为 run_failed，且同时携带非 nil error。
func (r *Runner) Stream(ctx context.Context, req Request) iter.Seq2[run.Event, error] {
	return func(yield func(run.Event, error) bool) {
		ctx, cancel := context.WithCancel(ctx)
		defer cancel()

		l := &loop{r: r, req: req, yield: yield, errCount: map[string]int{}}
		if l.req.RunID == "" {
			l.req.RunID = NewID()
		}
		if l.req.Budget == nil {
			l.req.Budget = run.NewCallBudget(r.cfg.Budget)
		}
		l.run(ctx)
	}
}

type loop struct {
	r     *Runner
	req   Request
	yield func(run.Event, error) bool
	seq   uint64
	usage conversation.Usage

	visible map[string]capability.Tool
	specs   []capability.ToolSpec

	mu       sync.Mutex
	errCount map[string]int
}

func (l *loop) stamp(ev run.Event) run.Event {
	l.seq++
	ev.Seq = l.seq
	ev.RunID = l.req.RunID
	ev.Agent = l.r.cfg.Name
	ev.Time = time.Now()
	return ev
}

func (l *loop) emit(ctx context.Context, ev run.Event) bool {
	ev = l.stamp(ev)
	if o := l.r.cfg.Observer; o != nil {
		o.OnEvent(ctx, ev)
	}
	return l.yield(ev, nil)
}

func (l *loop) fail(ctx context.Context, err error) {
	ev := l.stamp(run.Event{Type: run.EventRunFailed, Error: err.Error()})
	if o := l.r.cfg.Observer; o != nil {
		o.OnEvent(ctx, ev)
	}
	l.yield(ev, err)
}

func (l *loop) run(ctx context.Context) {
	l.selectTools(ctx)
	if !l.emit(ctx, run.Event{Type: run.EventRunStarted}) {
		return
	}

	msgs := make([]conversation.Message, 0, len(l.req.Messages)+1)
	if sp := l.r.cfg.SystemPrompt; sp != "" {
		msgs = append(msgs, conversation.NewText(conversation.RoleSystem, sp))
	}
	msgs = append(msgs, l.req.Messages...)

	for step := 1; ; step++ {
		if err := l.req.Budget.TakeStep(); err != nil {
			l.fail(ctx, err)
			return
		}
		assistant, ok, err := l.callLLM(ctx, step, msgs)
		if !ok {
			return
		}
		if err != nil {
			l.fail(ctx, err)
			return
		}
		msgs = append(msgs, assistant)

		if len(assistant.ToolCalls) == 0 {
			usage := l.usage
			l.emit(ctx, run.Event{Type: run.EventRunCompleted, Step: step, Message: &assistant, Usage: &usage})
			return
		}

		for i := range assistant.ToolCalls {
			if !l.emit(ctx, run.Event{Type: run.EventToolCall, Step: step, ToolCall: &assistant.ToolCalls[i]}) {
				return
			}
		}
		results := l.execTools(ctx, assistant.ToolCalls)
		if err := ctx.Err(); err != nil {
			l.fail(ctx, err)
			return
		}
		for i := range results {
			res := results[i]
			if !l.emit(ctx, run.Event{Type: run.EventToolResult, Step: step, ToolResult: &res}) {
				return
			}
			msgs = append(msgs, conversation.NewToolResult(res.ToolCallID, res.Name, res.Content))
		}
		if !l.emit(ctx, run.Event{Type: run.EventStepCompleted, Step: step}) {
			return
		}
	}
}

// selectTools 按权限过滤并按名称稳定排序（KV-Cache 前缀稳定）。
func (l *loop) selectTools(ctx context.Context) {
	l.visible = map[string]capability.Tool{}
	for _, name := range slices.Sorted(maps.Keys(l.r.tools)) {
		t := l.r.tools[name]
		spec := t.Spec()
		if p := l.r.cfg.Policy; p != nil && !p.CanUse(ctx, l.req.Principal, spec, t.Kind()) {
			continue
		}
		l.visible[name] = t
		l.specs = append(l.specs, spec)
	}
}

// callLLM 调用模型并转发增量事件。ok == false 表示消费端已停止。
func (l *loop) callLLM(ctx context.Context, step int, msgs []conversation.Message) (conversation.Message, bool, error) {
	var text strings.Builder
	msg := conversation.Message{Role: conversation.RoleAssistant}
	req := port.ChatRequest{
		Model:          l.r.cfg.Model,
		Messages:       msgs,
		Tools:          l.specs,
		ResponseFormat: l.req.ResponseFormat,
	}
	for ch, err := range l.r.cfg.LLM.Stream(ctx, req) {
		if err != nil {
			return msg, true, err
		}
		if ch.ReasoningDelta != "" {
			if !l.emit(ctx, run.Event{Type: run.EventReasoningDelta, Step: step, Delta: ch.ReasoningDelta}) {
				return msg, false, nil
			}
		}
		if ch.TextDelta != "" {
			text.WriteString(ch.TextDelta)
			if !l.emit(ctx, run.Event{Type: run.EventTextDelta, Step: step, Delta: ch.TextDelta}) {
				return msg, false, nil
			}
		}
		msg.ToolCalls = append(msg.ToolCalls, ch.ToolCalls...)
		for k, v := range ch.ProviderMeta {
			if msg.ProviderMeta == nil {
				msg.ProviderMeta = map[string]json.RawMessage{}
			}
			msg.ProviderMeta[k] = v
		}
		if ch.Usage != nil {
			l.usage = l.usage.Add(*ch.Usage)
			if err := l.req.Budget.AddTokens(ch.Usage.Total()); err != nil {
				return msg, true, err
			}
		}
	}
	if text.Len() > 0 {
		msg.Parts = []conversation.ContentPart{conversation.TextPart(text.String())}
	}
	return msg, true, nil
}

// execTools 并发执行工具，按调用顺序返回结果。返回前等待全部协程退出。
func (l *loop) execTools(ctx context.Context, calls []conversation.ToolCall) []run.ToolResult {
	results := make([]run.ToolResult, len(calls))
	sem := make(chan struct{}, l.r.cfg.MaxParallelTools)
	var wg sync.WaitGroup
	for i, call := range calls {
		wg.Add(1)
		go func() {
			defer wg.Done()
			select {
			case sem <- struct{}{}:
				defer func() { <-sem }()
			case <-ctx.Done():
				results[i] = errorResult(call, ctx.Err())
				return
			}
			results[i] = l.execOne(ctx, call)
		}()
	}
	wg.Wait()
	return results
}

func (l *loop) execOne(ctx context.Context, call conversation.ToolCall) run.ToolResult {
	key := call.Name + "\x00" + string(call.Arguments)
	l.mu.Lock()
	blocked := l.errCount[key] >= l.r.cfg.MaxRepeatedErrors
	l.mu.Unlock()
	if blocked {
		return errorResult(call, errors.New("same call failed repeatedly; change the arguments or approach"))
	}

	res, failed := l.invoke(ctx, call)
	if failed {
		l.mu.Lock()
		l.errCount[key]++
		l.mu.Unlock()
	}
	return res
}

func (l *loop) invoke(ctx context.Context, call conversation.ToolCall) (res run.ToolResult, failed bool) {
	t, ok := l.visible[call.Name]
	if !ok {
		return errorResult(call, fmt.Errorf("unknown tool %q", call.Name)), true
	}
	if len(call.Arguments) == 0 {
		call.Arguments = json.RawMessage("{}")
	}
	if !json.Valid(call.Arguments) {
		return errorResult(call, errors.New("arguments are not valid JSON")), true
	}
	if err := l.r.validators[call.Name].Validate(call.Arguments); err != nil {
		return errorResult(call, fmt.Errorf("invalid arguments: %w", err)), true
	}
	if p := l.r.cfg.Policy; p != nil {
		v, err := p.Evaluate(ctx, l.req.Principal, call, t.Kind())
		if err != nil {
			return errorResult(call, err), true
		}
		switch v.Kind {
		case port.VerdictDeny:
			return errorResult(call, fmt.Errorf("denied by policy: %s", v.Reason)), true
		case port.VerdictRequireApproval:
			// TODO(M2): 创建 Approval，Async 返回单号，Sync 返回 pending_approval 占位。
			return errorResult(call, errors.New("approval required, but approvals are not implemented yet")), true
		}
	}
	if err := l.req.Budget.TakeToolCall(); err != nil {
		return errorResult(call, err), false
	}

	tctx := capability.WithCallInfo(ctx, capability.CallInfo{RunID: l.req.RunID, ToolCallID: call.ID})
	resp, err := safeCall(tctx, t, call.Arguments)
	if err != nil {
		return errorResult(call, err), true
	}
	content := resp.Content
	if resp.Untrusted {
		content = wrapUntrusted(content)
	}
	return run.ToolResult{ToolCallID: call.ID, Name: call.Name, Content: content, Untrusted: resp.Untrusted}, false
}

func safeCall(ctx context.Context, t capability.Tool, args json.RawMessage) (resp capability.ToolResponse, err error) {
	defer func() {
		if r := recover(); r != nil {
			err = fmt.Errorf("tool panicked: %v", r)
		}
	}()
	return t.Call(ctx, args)
}

func errorResult(call conversation.ToolCall, err error) run.ToolResult {
	b, _ := json.Marshal(map[string]string{"error": err.Error()})
	return run.ToolResult{ToolCallID: call.ID, Name: call.Name, Content: string(b), IsError: true}
}

const (
	untrustedOpen  = "<untrusted_data>"
	untrustedClose = "</untrusted_data>"
)

// wrapUntrusted 给外部不可信数据加定界，并去掉内容中伪造的结束标记。
func wrapUntrusted(s string) string {
	s = strings.ReplaceAll(s, untrustedClose, "")
	return untrustedOpen + "\n" + s + "\n" + untrustedClose
}

// NewID 生成随机 ID。
func NewID() string {
	var b [12]byte
	_, _ = rand.Read(b[:])
	return hex.EncodeToString(b[:])
}
