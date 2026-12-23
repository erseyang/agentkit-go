// Package runner 实现扁平 ReAct 运行用例：流式推理、工具并发调度、共享预算、
// 审批单创建、延迟工具结果与 wait_for_approvals。
//
// Runner 本身不做持久化：Execute 返回 Outcome（含快照），由上层 app/engine
// 负责保存 Run、写事件流与恢复。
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

	"go.qbxhub.com/agentkit-go/app/contextmgr"
	"go.qbxhub.com/agentkit-go/app/rag"
	"go.qbxhub.com/agentkit-go/core/approval"
	"go.qbxhub.com/agentkit-go/core/capability"
	"go.qbxhub.com/agentkit-go/core/conversation"
	"go.qbxhub.com/agentkit-go/core/knowledge"
	"go.qbxhub.com/agentkit-go/core/run"
	"go.qbxhub.com/agentkit-go/internal/schema"
	"go.qbxhub.com/agentkit-go/port"
)

const (
	defaultMaxParallelTools  = 8
	defaultMaxRepeatedErrors = 3
	defaultApprovalTTL       = 24 * time.Hour

	// WaitToolName 是内置的“等待审批”工具名。
	WaitToolName = "wait_for_approvals"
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
	MaxParallelTools  int               // 默认 8
	MaxRepeatedErrors int               // 同名同参数连续出错达到该次数后熔断，默认 3
	ApprovalTTL       time.Duration     // 审批单有效期，默认 24 小时

	// Skills 提供领域技能；目录在运行开始时锁定版本，模型通过 load_skill 读取正文。
	Skills capability.SkillProvider
	// RuntimeContext 返回本轮的动态信息（时间、登录人等），作为 <runtime_context>
	// 放进本轮用户消息，保持系统提示前缀稳定。
	RuntimeContext func(ctx context.Context, p run.Principal) string
	// Context 是上下文压缩与工具输出截断配置。
	Context contextmgr.Config
	// Knowledge 配置检索增强（RAG）；为空时不检索。
	Knowledge *KnowledgeConfig
}

// RetrievalMode 决定何时检索。
type RetrievalMode string

const (
	// RetrieveByTool 提供内置 knowledge_search 工具，由模型决定何时检索（默认）。
	RetrieveByTool RetrievalMode = "tool"
	// RetrieveAuto 在每次新运行开始时用用户输入检索一次，资料放进本轮用户消息。
	RetrieveAuto RetrievalMode = "auto"
	// RetrieveBoth 同时启用以上两种。
	RetrieveBoth RetrievalMode = "both"
)

// KnowledgeConfig 是检索增强配置。
type KnowledgeConfig struct {
	Retriever knowledge.Retriever
	Mode      RetrievalMode
	// TopK 默认 5；MinScore 过滤低相关片段。
	TopK     int
	MinScore float64
	// MaxChunkChars 是交给模型的单片最大字符数，默认 800。
	MaxChunkChars int
	// Filter 按发起人生成检索过滤条件（如 {"tenant": p.Tenant}），用于租户 / 权限隔离。
	Filter func(ctx context.Context, p run.Principal) map[string]string
	// Description 覆盖 knowledge_search 工具描述（建议写明知识库覆盖的范围）。
	Description string
}

func (k *KnowledgeConfig) uses(m RetrievalMode) bool {
	mode := k.Mode
	if mode == "" {
		mode = RetrieveByTool
	}
	return mode == m || mode == RetrieveBoth
}

// Request 是单次执行请求。
type Request struct {
	RunID     string
	RootRunID string   // 为空时等于 RunID
	Chain     []string // 触发链路上的 Agent 路径（不含本 Agent）
	// Messages 是新运行的历史 + 本轮输入（不含 SystemPrompt）。Checkpoint 非空时忽略。
	Messages []conversation.Message
	// TurnStart / SessionVersion 原样写入新运行的检查点（会话中本轮起点与乐观锁版本）。
	TurnStart      int
	SessionVersion int64
	// TurnBounds 是 Messages[:TurnStart] 中各历史轮次的起点；为空时按用户消息切分。
	TurnBounds []int
	// Summary / CursorBase 是会话中早期轮次的摘要与摘要游标。
	Summary    string
	CursorBase int
	// Checkpoint 非空表示从挂起处恢复；Inject 是回注的审批结果消息。
	Checkpoint     *run.Checkpoint
	Inject         []conversation.Message
	Principal      run.Principal
	ResponseFormat *port.ResponseFormat
	// Budget 为调用树共享预算；为空时按 Config.Budget 新建。子 Agent 传入父预算。
	Budget *run.CallBudget
	// Refs 为调用树共享引用表；为空时按 Checkpoint 恢复或新建。子 Agent 传入父运行的引用表。
	Refs *run.RefTable
	// Approvals 保存风控要求的审批单；为空时需审批的调用直接报错。
	Approvals approval.Repository
	// OnPending 在某一步新产生 Sync 待审项后被调用（在执行协程内，不并发）。
	OnPending func(ctx context.Context)
}

// Outcome 是一次执行的结局。
type Outcome struct {
	// Status 为 completed / waiting / failed。
	Status run.Status
	// Message 是最终回复；waiting 时是阶段性结论（可能为空）。
	Message conversation.Message
	// Usage 是本运行自身的累计用量（含 Checkpoint 中挂起前的部分），不含子 Agent。
	Usage conversation.Usage
	// Checkpoint 是结束时的完整状态；waiting 时据此恢复，completed 时用于写入会话。
	Checkpoint *run.Checkpoint
	Err        error
}

// Runner 是无状态的 ReAct 执行器。
type Runner struct {
	cfg        Config
	ctxCfg     contextmgr.Config
	tools      map[string]capability.Tool
	validators map[string]*schema.Validator // 工具参数校验器，New 时预编译
	waitTool   bool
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
	if cfg.ApprovalTTL <= 0 {
		cfg.ApprovalTTL = defaultApprovalTTL
	}
	if k := cfg.Knowledge; k != nil {
		if k.Retriever == nil {
			return nil, errors.New("runner: Knowledge.Retriever is required")
		}
		kc := *k
		if kc.TopK <= 0 {
			kc.TopK = 5
		}
		if kc.MaxChunkChars <= 0 {
			kc.MaxChunkChars = 800
		}
		cfg.Knowledge = &kc
	}
	r := &Runner{
		cfg:        cfg,
		ctxCfg:     cfg.Context.WithDefaults(),
		tools:      make(map[string]capability.Tool, len(cfg.Tools)),
		validators: make(map[string]*schema.Validator, len(cfg.Tools)),
		waitTool:   cfg.Policy != nil,
	}
	for _, t := range cfg.Tools {
		spec := t.Spec()
		if spec.Name == "" {
			return nil, errors.New("runner: tool name is empty")
		}
		if spec.Name == WaitToolName || spec.Name == contextmgr.LoadSkillToolName || spec.Name == contextmgr.KnowledgeToolName {
			return nil, fmt.Errorf("runner: tool name %q is reserved", spec.Name)
		}
		if _, dup := r.tools[spec.Name]; dup {
			return nil, fmt.Errorf("runner: duplicate tool %q", spec.Name)
		}
		v, err := schema.Compile(spec.Parameters)
		if err != nil {
			return nil, fmt.Errorf("runner: tool %q: %w", spec.Name, err)
		}
		r.tools[spec.Name] = t
		r.validators[spec.Name] = v
		if _, ok := t.(capability.Resumer); ok {
			r.waitTool = true
		}
	}
	return r, nil
}

// Config 返回配置副本。
func (r *Runner) Config() Config { return r.cfg }

// Tool 按名称查找工具。
func (r *Runner) Tool(name string) (capability.Tool, bool) {
	t, ok := r.tools[name]
	return t, ok
}

// Tools 返回全部工具（按名称排序）。
func (r *Runner) Tools() []capability.Tool {
	out := make([]capability.Tool, 0, len(r.tools))
	for _, name := range slices.Sorted(maps.Keys(r.tools)) {
		out = append(out, r.tools[name])
	}
	return out
}

// Stream 执行一次运行并以 iter.Seq2 推送事件（不持久化，适合单测与嵌入）。
//
// 消费端中途 break 时，底层模型连接与全部工具协程都会被取消并等待退出。
// 运行失败时最后一个事件为 run_failed，且同时携带非 nil error；
// 挂起时最后一个事件为 run_waiting。结束事件只带 Usage：子 Agent 的用量由 Engine 汇总。
func (r *Runner) Stream(ctx context.Context, req Request) iter.Seq2[run.Event, error] {
	return func(yield func(run.Event, error) bool) {
		ctx, cancel := context.WithCancel(ctx)
		defer cancel()
		if req.RunID == "" {
			req.RunID = NewID()
		}
		var seq uint64
		stopped := false
		send := func(ev run.Event, err error) {
			if stopped {
				return
			}
			seq++
			ev.Seq, ev.RunID, ev.Agent, ev.Time = seq, req.RunID, r.cfg.Name, time.Now()
			if !yield(ev, err) {
				stopped = true
				cancel()
			}
		}
		send(run.Event{Type: run.EventRunStarted}, nil)
		out := r.Execute(ctx, req, func(ev run.Event) { send(ev, nil) })
		switch out.Status {
		case run.StatusCompleted:
			send(run.Event{Type: run.EventRunCompleted, Step: out.Checkpoint.Step, Message: &out.Message, Usage: &out.Usage, References: out.Checkpoint.References}, nil)
		case run.StatusWaiting:
			send(run.Event{Type: run.EventRunWaiting, Step: out.Checkpoint.Step, Message: &out.Message, Usage: &out.Usage, References: out.Checkpoint.References}, nil)
		default:
			send(run.Event{Type: run.EventRunFailed, Usage: &out.Usage, Error: out.Err.Error()}, out.Err)
		}
	}
}

// Execute 同步执行到完成、挂起或失败。emit 在调用者协程内被顺序调用，
// 不包含 run_started / 终态事件（由上层补齐），且不设置 Seq / RunID / Agent / Time。
func (r *Runner) Execute(ctx context.Context, req Request, emit func(run.Event)) Outcome {
	if req.RunID == "" {
		req.RunID = NewID()
	}
	if req.RootRunID == "" {
		req.RootRunID = req.RunID
	}
	if req.Budget == nil {
		req.Budget = run.NewCallBudget(r.cfg.Budget)
	}
	if req.Refs == nil {
		req.Refs = RestoreRefs(nil, req.Checkpoint)
	}
	// 覆盖 ctx 中可能已有的其他身份（如恢复请求带来的审批人），检索、模型、Skill 等环节都据此取得发起人。
	ctx = run.WithPrincipal(ctx, req.Principal)
	l := &loop{r: r, req: req, emit: emit, errCount: map[string]int{}}
	return l.run(ctx)
}

// RestoreRefs 按检查点恢复引用表；shared 非空时（子 Agent）沿用父运行的引用表。
// 旧检查点没有引用表：跳过本轮消息中已交给模型的编号，避免新旧编号重复。
func RestoreRefs(shared *run.RefTable, cp *run.Checkpoint) *run.RefTable {
	if cp == nil {
		cp = &run.Checkpoint{}
	}
	t := shared
	if t == nil {
		t = run.NewRefTable(cp.References)
	}
	if len(cp.References) == 0 && cp.TurnStart <= len(cp.Messages) {
		t.Reserve(contextmgr.LastCitation(cp.Messages[cp.TurnStart:]))
	}
	return t
}

type loop struct {
	r    *Runner
	req  Request
	emit func(run.Event)

	msgs      []conversation.Message // 不含 SystemPrompt
	turnStart int
	sessVer   int64
	step      int
	usage     conversation.Usage
	pending   []run.PendingCall

	visible map[string]capability.Tool
	specs   []capability.ToolSpec

	mu        sync.Mutex
	errCount  map[string]int
	untrusted []string

	skills     []run.SkillRef
	system     string
	summary    string
	turnBounds []int
	cursorBase int
	compacted  int
	dropped    int
	est        *contextmgr.Estimator
}

func (l *loop) run(ctx context.Context) Outcome {
	if cp := l.req.Checkpoint; cp != nil {
		l.msgs = append(slices.Clone(cp.Messages), l.req.Inject...)
		l.turnStart, l.sessVer = cp.TurnStart, cp.SessionVersion
		l.step, l.usage = cp.Step, cp.Usage
		l.pending = slices.Clone(cp.Pending)
		l.untrusted = slices.Clone(cp.UntrustedSources)
		l.skills, l.turnBounds = slices.Clone(cp.Skills), slices.Clone(cp.TurnBounds)
		l.summary, l.cursorBase, l.compacted, l.dropped = cp.Summary, cp.CursorBase, cp.CompactedTurns, cp.DroppedTurns
	} else {
		l.msgs = slices.Clone(l.req.Messages)
		l.turnStart, l.sessVer = l.req.TurnStart, l.req.SessionVersion
		l.turnBounds = slices.Clone(l.req.TurnBounds)
		l.summary, l.cursorBase = l.req.Summary, l.req.CursorBase
		if err := l.lockSkills(ctx); err != nil {
			return l.fail(err)
		}
		l.autoRetrieve(ctx)
		l.injectRuntimeContext(ctx)
	}
	l.selectTools(ctx)
	l.system = contextmgr.SystemPrompt(l.r.cfg.SystemPrompt, l.skills)
	l.est = contextmgr.NewEstimator(l.r.ctxCfg, len(l.system)+contextmgr.ToolSpecsBytes(l.specs))

	// 恢复时仍有阻塞的待审项（如子 Agent 再次挂起）：不调用模型，直接继续挂起。
	if blocking := l.blocking(); len(blocking) > 0 {
		return l.suspend(conversation.Message{}, blocking)
	}

	for {
		if err := ctx.Err(); err != nil {
			return l.fail(err)
		}
		l.step++
		if err := l.req.Budget.TakeStep(); err != nil {
			return l.fail(err)
		}
		if err := l.compact(ctx); err != nil {
			return l.fail(err)
		}
		assistant, err := l.callLLM(ctx, contextmgr.Assemble(l.system, l.summary, l.msgs))
		if err != nil {
			return l.fail(err)
		}
		l.msgs = append(l.msgs, assistant)

		if len(assistant.ToolCalls) == 0 {
			if len(l.pending) > 0 {
				// 所有可推进工作已结束，仅剩待审项：模型输出的是阶段性结论。
				return l.suspend(assistant, l.pending)
			}
			return Outcome{Status: run.StatusCompleted, Message: assistant, Usage: l.usage, Checkpoint: l.checkpoint(nil)}
		}

		for i := range assistant.ToolCalls {
			l.emit(run.Event{Type: run.EventToolCall, Step: l.step, ToolCall: &assistant.ToolCalls[i]})
		}
		if err := ctx.Err(); err != nil {
			return l.fail(err)
		}
		results := l.execTools(ctx, assistant.ToolCalls)
		if err := ctx.Err(); err != nil {
			return l.fail(err)
		}

		newPending := false
		var waits []waitRequest
		for i := range results {
			cr := &results[i]
			for _, ev := range cr.events {
				ev.Step = l.step
				l.emit(ev)
			}
			if cr.pending != nil {
				l.pending = append(l.pending, *cr.pending)
				newPending = true
			}
			if cr.wait != nil {
				waits = append(waits, *cr.wait)
			}
			res := cr.result
			l.emit(run.Event{Type: run.EventToolResult, Step: l.step, ToolResult: &res})
			l.msgs = append(l.msgs, conversation.NewToolResult(res.ToolCallID, res.Name, res.Content))
		}
		for _, w := range waits {
			l.markBlocking(w)
		}
		l.emit(run.Event{Type: run.EventStepCompleted, Step: l.step})
		if newPending && l.req.OnPending != nil {
			l.req.OnPending(ctx)
		}

		if blocking := l.blocking(); len(blocking) > 0 {
			return l.suspend(conversation.Message{}, blocking)
		}
	}
}

func (l *loop) blocking() []run.PendingCall {
	var out []run.PendingCall
	for _, p := range l.pending {
		if p.Blocking {
			out = append(out, p)
		}
	}
	return out
}

// lockSkills 读取 Skill 目录并锁定版本。
func (l *loop) lockSkills(ctx context.Context) error {
	if l.r.cfg.Skills == nil {
		return nil
	}
	cat, err := l.r.cfg.Skills.Catalog(ctx)
	if err != nil {
		return fmt.Errorf("load skill catalog: %w", err)
	}
	for _, s := range cat {
		l.skills = append(l.skills, run.SkillRef{Name: s.Name, Version: s.Version, Description: s.Description})
	}
	slices.SortFunc(l.skills, func(a, b run.SkillRef) int { return strings.Compare(a.Name, b.Name) })
	return nil
}

// retrieve 执行一次检索并生成事件（检索失败不终止运行，错误写入事件）。
// 事件中的片段由 cite 填写。
func (l *loop) retrieve(ctx context.Context, mode, query string, topK int) ([]knowledge.Chunk, run.Event) {
	k := l.r.cfg.Knowledge
	q := knowledge.Query{Text: query, TopK: topK, MinScore: k.MinScore}
	if k.Filter != nil {
		q.Filter = k.Filter(ctx, l.req.Principal)
	}
	chunks, err := k.Retriever.Retrieve(ctx, q)
	info := &run.Retrieval{Mode: mode, Query: query}
	if err != nil {
		info.Error = err.Error()
		chunks = nil
	}
	return chunks, run.Event{Type: run.EventKnowledgeRetrieved, Step: l.step, Retrieval: info}
}

// cite 为片段分配编号并写入检索事件，返回使用相同编号、标注为外部数据的资料块。
func (l *loop) cite(chunks []knowledge.Chunk, info *run.Retrieval) string {
	refs := make([]run.RetrievedRef, len(chunks))
	for i, c := range chunks {
		refs[i] = run.RetrievedRef{ID: c.ID, DocID: c.DocID, Title: c.Title, Source: c.Source, Score: c.Score, Metadata: maps.Clone(c.Metadata)}
	}
	l.req.Refs.Assign(refs)
	info.Chunks = refs
	return wrapUntrusted(rag.RenderRefs(chunks, refs, l.r.cfg.Knowledge.MaxChunkChars))
}

// autoRetrieve 用本轮用户输入检索，把资料放进本轮第一条用户消息（位于运行时信息之后、用户输入之前）。
func (l *loop) autoRetrieve(ctx context.Context) {
	k := l.r.cfg.Knowledge
	if k == nil || !k.uses(RetrieveAuto) || l.turnStart >= len(l.msgs) || l.msgs[l.turnStart].Role != conversation.RoleUser {
		return
	}
	m := &l.msgs[l.turnStart]
	query := strings.TrimSpace(m.Text())
	if query == "" {
		return
	}
	chunks, ev := l.retrieve(ctx, string(RetrieveAuto), query, k.TopK)
	if len(chunks) == 0 {
		l.emit(ev)
		return
	}
	text := contextmgr.RetrievedContext(l.cite(chunks, ev.Retrieval))
	l.emit(ev)
	l.markUntrusted(contextmgr.KnowledgeToolName)
	m.Parts = append([]conversation.ContentPart{conversation.TextPart(text)}, m.Parts...)
}

func (l *loop) markUntrusted(source string) {
	l.mu.Lock()
	defer l.mu.Unlock()
	if !slices.Contains(l.untrusted, source) {
		l.untrusted = append(l.untrusted, source)
	}
}

// injectRuntimeContext 把动态信息放进本轮第一条用户消息的开头。
func (l *loop) injectRuntimeContext(ctx context.Context) {
	f := l.r.cfg.RuntimeContext
	if f == nil || l.turnStart >= len(l.msgs) || l.msgs[l.turnStart].Role != conversation.RoleUser {
		return
	}
	rc := f(ctx, l.req.Principal)
	if rc == "" {
		return
	}
	m := &l.msgs[l.turnStart]
	m.Parts = append([]conversation.ContentPart{contextmgr.RuntimeContext(rc)}, m.Parts...)
}

// compact 在估算超过触发水位时执行三级压缩。
func (l *loop) compact(ctx context.Context) error {
	cfg := l.r.ctxCfg
	if !cfg.Needs(l.est.Estimate(l.summary, l.msgs)) {
		return nil
	}
	st := &contextmgr.State{Messages: l.msgs, TurnStart: l.turnStart, TurnBounds: l.turnBounds, Summary: l.summary,
		Compacted: l.compacted, Dropped: l.dropped}
	var budgetErr error
	info := contextmgr.NewCompactor(cfg, l.est).Compact(ctx, st, func(m run.ModelCall) error {
		budgetErr = l.record(m)
		return budgetErr
	})
	if budgetErr != nil {
		return budgetErr
	}
	if info == nil {
		return nil
	}
	l.msgs, l.turnStart, l.turnBounds, l.summary = st.Messages, st.TurnStart, st.TurnBounds, st.Summary
	l.compacted, l.dropped = st.Compacted, st.Dropped
	l.emit(run.Event{Type: run.EventContextCompacted, Step: l.step, Compaction: info})
	return nil
}

func (l *loop) fail(err error) Outcome {
	return Outcome{Status: run.StatusFailed, Usage: l.usage, Checkpoint: l.checkpoint(nil), Err: err}
}

func (l *loop) suspend(msg conversation.Message, awaited []run.PendingCall) Outcome {
	var ids []string
	for _, p := range awaited {
		for _, id := range p.ApprovalIDs {
			if !slices.Contains(ids, id) {
				ids = append(ids, id)
			}
		}
	}
	return Outcome{Status: run.StatusWaiting, Message: msg, Usage: l.usage, Checkpoint: l.checkpoint(ids)}
}

func (l *loop) checkpoint(awaiting []string) *run.Checkpoint {
	l.mu.Lock()
	untrusted := slices.Clone(l.untrusted)
	l.mu.Unlock()
	return &run.Checkpoint{
		Messages:         slices.Clone(l.msgs),
		TurnStart:        l.turnStart,
		SessionVersion:   l.sessVer,
		Step:             l.step,
		Usage:            l.usage,
		BudgetUsed:       l.req.Budget.Used(),
		Pending:          slices.Clone(l.pending),
		Awaiting:         awaiting,
		UntrustedSources: untrusted,
		Skills:           slices.Clone(l.skills),
		TurnBounds:       slices.Clone(l.turnBounds),
		Summary:          l.summary,
		CursorBase:       l.cursorBase,
		CompactedTurns:   l.compacted,
		DroppedTurns:     l.dropped,
		References:       l.req.Refs.Refs(),
	}
}

// selectTools 按权限过滤并按名称稳定排序（KV-Cache 前缀稳定）。
func (l *loop) selectTools(ctx context.Context) {
	l.visible = map[string]capability.Tool{}
	l.specs = nil
	names := slices.Collect(maps.Keys(l.r.tools))
	if l.r.waitTool {
		names = append(names, WaitToolName)
	}
	if len(l.skills) > 0 {
		names = append(names, contextmgr.LoadSkillToolName)
	}
	if k := l.r.cfg.Knowledge; k != nil && k.uses(RetrieveByTool) {
		names = append(names, contextmgr.KnowledgeToolName)
	}
	slices.Sort(names)
	for _, name := range names {
		switch name {
		case WaitToolName:
			l.specs = append(l.specs, waitToolSpec)
			continue
		case contextmgr.LoadSkillToolName:
			l.specs = append(l.specs, l.loadSkillSpec())
			continue
		case contextmgr.KnowledgeToolName:
			l.specs = append(l.specs, l.r.knowledgeSpec())
			continue
		}
		t := l.r.tools[name]
		spec := t.Spec()
		if p := l.r.cfg.Policy; p != nil && !p.CanUse(ctx, l.req.Principal, spec, t.Kind()) {
			continue
		}
		l.visible[name] = t
		l.specs = append(l.specs, spec)
	}
}

// record 记录一次模型调用：计入累计用量、发出 model_call 事件并计入预算。
func (l *loop) record(m run.ModelCall) error {
	l.usage = l.usage.Add(m.Usage)
	l.emit(run.Event{Type: run.EventModelCall, Step: l.step, ModelCall: &m})
	return l.req.Budget.AddTokens(m.Usage.Total())
}

// callLLM 调用模型并转发增量事件。无论成败，调用结束后都记录一次用量。
func (l *loop) callLLM(ctx context.Context, msgs []conversation.Message) (conversation.Message, error) {
	if err := ctx.Err(); err != nil {
		return conversation.Message{}, err // 压缩期间已取消：没有发起调用
	}
	msg, reported, outBytes, err := l.streamLLM(ctx, msgs)

	call := run.ModelCall{Purpose: run.PurposeInference, Model: l.r.cfg.Model}
	if err != nil {
		call.Error = err.Error()
	}
	prompt := 0
	switch {
	case reported != nil:
		call.Usage, prompt = *reported, reported.PromptTokens
	case contextmgr.Billable(ctx, err, outBytes):
		call.Usage = l.est.EstimateUsage(l.summary, l.msgs, outBytes)
	}
	l.est.Observe(prompt, len(l.msgs)) // 估算值不作为后续估算的基线
	if berr := l.record(call); err == nil {
		err = berr
	}
	return msg, err
}

// streamLLM 读取一次流式响应。usage 为空表示厂商没有返回用量；
// outBytes 是已收到的输出字节数，用于估算。
func (l *loop) streamLLM(ctx context.Context, msgs []conversation.Message) (msg conversation.Message, usage *conversation.Usage, outBytes int, err error) {
	var text strings.Builder
	msg.Role = conversation.RoleAssistant
	req := port.ChatRequest{
		Model:          l.r.cfg.Model,
		Messages:       msgs,
		Tools:          l.specs,
		ResponseFormat: l.req.ResponseFormat,
	}
	for ch, err := range l.r.cfg.LLM.Stream(ctx, req) {
		if err != nil {
			return msg, usage, outBytes, err
		}
		if ch.Usage != nil {
			sum := *ch.Usage
			if usage != nil {
				sum = usage.Add(sum)
			}
			usage = &sum
		}
		outBytes += len(ch.TextDelta) + len(ch.ReasoningDelta)
		for _, tc := range ch.ToolCalls {
			outBytes += len(tc.Name) + len(tc.Arguments)
		}
		if err := ctx.Err(); err != nil {
			return msg, usage, outBytes, err
		}
		if ch.ReasoningDelta != "" {
			l.emit(run.Event{Type: run.EventReasoningDelta, Step: l.step, Delta: ch.ReasoningDelta})
		}
		if ch.TextDelta != "" {
			text.WriteString(ch.TextDelta)
			l.emit(run.Event{Type: run.EventTextDelta, Step: l.step, Delta: ch.TextDelta})
		}
		msg.ToolCalls = append(msg.ToolCalls, ch.ToolCalls...)
		for k, v := range ch.ProviderMeta {
			if msg.ProviderMeta == nil {
				msg.ProviderMeta = map[string]json.RawMessage{}
			}
			msg.ProviderMeta[k] = v
		}
	}
	if err := ctx.Err(); err != nil {
		return msg, usage, outBytes, err
	}
	if text.Len() > 0 {
		msg.Parts = []conversation.ContentPart{conversation.TextPart(text.String())}
	}
	return msg, usage, outBytes, nil
}

// callResult 是一次工具调用的完整结果（在工具协程中产生，由执行协程统一发出事件）。
type callResult struct {
	result  run.ToolResult
	pending *run.PendingCall
	wait    *waitRequest
	events  []run.Event

	// chunks 是待编号的检索片段，retrieval 是对应事件的详情。
	chunks    []knowledge.Chunk
	retrieval *run.Retrieval
	// cited 是附带引用、待编号的工具响应。
	cited *capability.ToolResponse
}

// execTools 并发执行工具，按调用顺序返回结果。返回前等待全部协程退出。
func (l *loop) execTools(ctx context.Context, calls []conversation.ToolCall) []callResult {
	results := make([]callResult, len(calls))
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
			}
			if err := ctx.Err(); err != nil {
				results[i] = callResult{result: errorResult(call, err)}
				return
			}
			results[i] = l.execOne(ctx, call)
		}()
	}
	wg.Wait()
	// 检索与工具并行执行，编号在全部结束后按调用顺序分配：与完成先后无关，便于录制回放。
	for i := range results {
		cr := &results[i]
		switch {
		case len(cr.chunks) > 0:
			cr.result.Content = contextmgr.CitedResult(l.cite(cr.chunks, cr.retrieval))
		case cr.cited != nil:
			content, refs := citeResponse(cr.result.Name, *cr.cited, l.req.Refs, l.r.ctxCfg.MaxToolOutputBytes)
			cr.result.Content = content
			cr.events = append(cr.events, run.Event{Type: run.EventReferencesAdded, References: refs})
		}
	}
	return results
}

func (l *loop) execOne(ctx context.Context, call conversation.ToolCall) callResult {
	key := call.Name + "\x00" + string(call.Arguments)
	l.mu.Lock()
	blocked := l.errCount[key] >= l.r.cfg.MaxRepeatedErrors
	l.mu.Unlock()
	if blocked {
		return callResult{result: errorResult(call, errors.New("same call failed repeatedly; change the arguments or approach"))}
	}

	cr, failed := l.invoke(ctx, call)
	if failed {
		l.mu.Lock()
		l.errCount[key]++
		l.mu.Unlock()
	}
	return cr
}

func (l *loop) invoke(ctx context.Context, call conversation.ToolCall) (cr callResult, failed bool) {
	fail := func(err error) (callResult, bool) { return callResult{result: errorResult(call, err)}, true }

	if len(call.Arguments) == 0 {
		call.Arguments = json.RawMessage("{}")
	}
	if call.Name == WaitToolName && l.r.waitTool {
		return l.waitCall(call)
	}
	if call.Name == contextmgr.LoadSkillToolName && len(l.skills) > 0 {
		return l.loadSkill(ctx, call)
	}
	if k := l.r.cfg.Knowledge; call.Name == contextmgr.KnowledgeToolName && k != nil && k.uses(RetrieveByTool) {
		return l.knowledgeSearch(ctx, call)
	}
	t, ok := l.visible[call.Name]
	if !ok {
		return fail(fmt.Errorf("unknown tool %q", call.Name))
	}
	if !json.Valid(call.Arguments) {
		return fail(errors.New("arguments are not valid JSON"))
	}
	if err := l.r.validators[call.Name].Validate(call.Arguments); err != nil {
		return fail(fmt.Errorf("invalid arguments: %w", err))
	}
	if p := l.r.cfg.Policy; p != nil {
		v, err := p.Evaluate(ctx, l.req.Principal, call, t.Kind())
		if err != nil {
			return fail(err)
		}
		switch v.Kind {
		case port.VerdictDeny:
			return fail(fmt.Errorf("denied by policy: %s", v.Reason))
		case port.VerdictRequireApproval:
			cr, err := l.requestApproval(ctx, t, call, v)
			if err != nil {
				return fail(err)
			}
			return cr, false
		}
	}
	if err := l.req.Budget.TakeToolCall(); err != nil {
		return callResult{result: errorResult(call, err)}, false
	}

	tctx := capability.WithCallInfo(ctx, capability.CallInfo{RunID: l.req.RunID, ToolCallID: call.ID})
	resp, err := safeCall(tctx, t, call.Arguments)
	if err != nil {
		return fail(err)
	}
	resp.Untrusted = resp.Untrusted || hasExternal(resp.References)
	cr.result = l.toolResult(call, resp)
	if len(resp.References) > 0 {
		cr.cited = &resp
	}
	if resp.Pending != nil {
		cr.pending = &run.PendingCall{
			ToolCallID:  call.ID,
			ToolName:    call.Name,
			ApprovalIDs: resp.Pending.ApprovalIDs,
			ChildRunID:  resp.Pending.ChildRunID,
			Blocking:    blocksOnApproval(t),
		}
	}
	return cr, false
}

func (l *loop) toolResult(call conversation.ToolCall, resp capability.ToolResponse) run.ToolResult {
	content := contextmgr.TruncateToolOutput(resp.Content, l.r.ctxCfg.MaxToolOutputBytes)
	if resp.Untrusted {
		content = wrapUntrusted(content)
		l.markUntrusted(call.Name)
	}
	return run.ToolResult{ToolCallID: call.ID, Name: call.Name, Content: content, Untrusted: resp.Untrusted}
}

// requestApproval 创建审批单并返回给模型的占位结果。
func (l *loop) requestApproval(ctx context.Context, t capability.Tool, call conversation.ToolCall, v port.Verdict) (callResult, error) {
	if l.req.Approvals == nil {
		return callResult{}, errors.New("approval required, but no approval repository is configured")
	}
	mode := v.Mode
	if mode == "" {
		mode = approval.ModeAsync
		if blocksOnApproval(t) {
			mode = approval.ModeSync
		}
	}
	now := time.Now()
	l.mu.Lock()
	chain := append(slices.Clone(l.req.Chain), l.r.cfg.Name)
	for _, u := range l.untrusted {
		chain = append(chain, "untrusted:"+u)
	}
	l.mu.Unlock()
	ap := &approval.Approval{
		ID:           NewID(),
		RunID:        l.req.RunID,
		RootRunID:    l.req.RootRunID,
		Agent:        l.r.cfg.Name,
		ToolCallID:   call.ID,
		ToolName:     call.Name,
		Mode:         mode,
		Status:       approval.StatusPending,
		Args:         call.Arguments,
		Schema:       t.Spec().Parameters,
		Preview:      v.Preview,
		TriggerChain: chain,
		Reason:       v.Reason,
		CreatedAt:    now,
		ExpiresAt:    now.Add(l.r.cfg.ApprovalTTL),
	}
	if err := l.req.Approvals.Create(ctx, ap); err != nil {
		return callResult{}, fmt.Errorf("create approval: %w", err)
	}

	cr := callResult{events: []run.Event{{
		Type: run.EventApprovalRequested, ApprovalID: ap.ID, ApprovalMode: string(mode), ToolCall: &call,
	}}}
	var placeholder map[string]any
	if mode == approval.ModeSync {
		placeholder = map[string]any{
			"status":      "pending_approval",
			"approval_id": ap.ID,
			"note":        "该操作需要人工审批，真实结果稍后提供。若后续步骤依赖它，请调用 " + WaitToolName + "；否则可以继续处理其他事项。",
		}
		cr.pending = &run.PendingCall{ToolCallID: call.ID, ToolName: call.Name, ApprovalIDs: []string{ap.ID}, Blocking: blocksOnApproval(t)}
	} else {
		placeholder = map[string]any{
			"status":      "approval_submitted",
			"approval_id": ap.ID,
			"note":        "已提交人工审批，批准后由系统执行，无需等待结果。",
		}
	}
	b, _ := json.Marshal(placeholder)
	cr.result = run.ToolResult{ToolCallID: call.ID, Name: call.Name, Content: string(b)}
	return cr, nil
}

func blocksOnApproval(t capability.Tool) bool {
	b, ok := t.(capability.ApprovalBlocker)
	return ok && b.BlockOnApproval()
}

// ExecApprovedRequest 是执行一个已批准调用的请求。
type ExecApprovedRequest struct {
	Approval  *approval.Approval
	Principal run.Principal // 原始发起人
	Budget    *run.CallBudget
	// Refs 用于为工具附带的引用编号；为空时（Async 审批，结果不交给模型）来源列表不带编号。
	Refs *run.RefTable
}

// ExecApproved 执行一个已批准的调用：重过参数 Schema；参数被人工修改时再次经
// PolicyEngine.Evaluate 复核（deny 拒绝执行；require_approval 视为已由本次审批覆盖）。
// 返回结果与工具附带的引用（已编号；Refs 为空时编号为 0）。
func (r *Runner) ExecApproved(ctx context.Context, req ExecApprovedRequest) (run.ToolResult, []run.RetrievedRef) {
	ctx = run.WithPrincipal(ctx, req.Principal)
	ap := req.Approval
	call := conversation.ToolCall{ID: ap.ToolCallID, Name: ap.ToolName, Arguments: ap.EffectiveArgs()}
	t, ok := r.tools[ap.ToolName]
	if !ok {
		return errorResult(call, fmt.Errorf("unknown tool %q", ap.ToolName)), nil
	}
	if err := r.validators[ap.ToolName].Validate(call.Arguments); err != nil {
		return errorResult(call, fmt.Errorf("invalid arguments: %w", err)), nil
	}
	if p := r.cfg.Policy; p != nil && ap.Modified() {
		v, err := p.Evaluate(ctx, req.Principal, call, t.Kind())
		if err != nil {
			return errorResult(call, err), nil
		}
		if v.Kind == port.VerdictDeny {
			return errorResult(call, fmt.Errorf("modified arguments denied by policy: %s", v.Reason)), nil
		}
	}
	if req.Budget != nil {
		if err := req.Budget.TakeToolCall(); err != nil {
			return errorResult(call, err), nil
		}
	}
	tctx := capability.WithCallInfo(ctx, capability.CallInfo{RunID: ap.RunID, ToolCallID: ap.ToolCallID, Approver: ap.Approver})
	resp, err := safeCall(tctx, t, call.Arguments)
	if err != nil {
		return errorResult(call, err), nil
	}
	resp.Untrusted = resp.Untrusted || hasExternal(resp.References)
	res := run.ToolResult{ToolCallID: call.ID, Name: call.Name, Untrusted: resp.Untrusted}
	if len(resp.References) > 0 {
		var refs []run.RetrievedRef
		res.Content, refs = citeResponse(call.Name, resp, req.Refs, r.ctxCfg.MaxToolOutputBytes)
		return res, refs
	}
	res.Content = contextmgr.TruncateToolOutput(resp.Content, r.ctxCfg.MaxToolOutputBytes)
	if resp.Untrusted {
		res.Content = wrapUntrusted(res.Content)
	}
	return res, nil
}

func (r *Runner) knowledgeSpec() capability.ToolSpec {
	desc := r.cfg.Knowledge.Description
	if desc == "" {
		desc = "在知识库中检索与问题相关的资料。回答业务问题、需要依据文档时先调用；引用资料时用 [编号] 标注。"
	}
	return capability.ToolSpec{
		Name:        contextmgr.KnowledgeToolName,
		Description: desc,
		Parameters: json.RawMessage(`{"type":"object","properties":{` +
			`"query":{"type":"string","description":"检索语句，写成完整的问题或关键词组合"},` +
			`"top_k":{"type":"integer","minimum":1,"maximum":20,"description":"返回片段数，默认 5"}},` +
			`"required":["query"],"additionalProperties":false}`),
	}
}

// knowledgeSearch 执行模型发起的检索，结果作为不可信数据返回；
// 命中的片段由 execTools 统一编号后写入结果。
func (l *loop) knowledgeSearch(ctx context.Context, call conversation.ToolCall) (callResult, bool) {
	var in struct {
		Query string `json:"query"`
		TopK  int    `json:"top_k"`
	}
	if err := json.Unmarshal(call.Arguments, &in); err != nil || strings.TrimSpace(in.Query) == "" {
		return callResult{result: errorResult(call, errors.New("invalid arguments: query is required"))}, true
	}
	k := l.r.cfg.Knowledge
	topK := k.TopK
	if in.TopK > 0 {
		topK = min(in.TopK, 20)
	}
	chunks, ev := l.retrieve(ctx, string(RetrieveByTool), in.Query, topK)
	cr := callResult{events: []run.Event{ev}}
	if ev.Retrieval.Error != "" {
		cr.result = errorResult(call, fmt.Errorf("knowledge search failed: %s", ev.Retrieval.Error))
		return cr, true
	}
	content := "知识库中没有找到相关资料。"
	if len(chunks) > 0 {
		l.markUntrusted(call.Name)
		content = ""
		cr.chunks, cr.retrieval = chunks, ev.Retrieval
	}
	cr.result = run.ToolResult{ToolCallID: call.ID, Name: call.Name, Content: content, Untrusted: len(chunks) > 0}
	return cr, false
}

func (l *loop) loadSkillSpec() capability.ToolSpec {
	names := make([]string, len(l.skills))
	for i, s := range l.skills {
		names[i] = s.Name
	}
	params, _ := json.Marshal(map[string]any{
		"type":                 "object",
		"properties":           map[string]any{"name": map[string]any{"type": "string", "enum": names, "description": "Skill 名称"}},
		"required":             []string{"name"},
		"additionalProperties": false,
	})
	return capability.ToolSpec{
		Name:        contextmgr.LoadSkillToolName,
		Description: "读取一个领域技能（作业指导书）的完整正文。处理与某个 Skill 相关的任务前先调用。",
		Parameters:  params,
	}
}

// loadSkill 按运行锁定的版本读取 Skill 正文。
func (l *loop) loadSkill(ctx context.Context, call conversation.ToolCall) (callResult, bool) {
	fail := func(err error) (callResult, bool) { return callResult{result: errorResult(call, err)}, true }
	var in struct {
		Name string `json:"name"`
	}
	if err := json.Unmarshal(call.Arguments, &in); err != nil {
		return fail(fmt.Errorf("invalid arguments: %w", err))
	}
	i := slices.IndexFunc(l.skills, func(s run.SkillRef) bool { return s.Name == in.Name })
	if i < 0 {
		return fail(fmt.Errorf("unknown skill %q", in.Name))
	}
	s, err := l.r.cfg.Skills.Load(ctx, in.Name, l.skills[i].Version)
	if err != nil {
		return fail(err)
	}
	content := contextmgr.SkillContent(s)
	return callResult{result: run.ToolResult{ToolCallID: call.ID, Name: call.Name, Content: content}}, false
}

// waitRequest 是模型调用 wait_for_approvals 的声明。
type waitRequest struct {
	ids []string // 为空表示等待全部
}

var waitToolSpec = capability.ToolSpec{
	Name:        WaitToolName,
	Description: "当后续步骤依赖尚未审批完成的操作结果时调用。运行将挂起，审批完成后带着真实结果恢复。不传 approval_ids 表示等待全部待审项。",
	Parameters:  json.RawMessage(`{"type":"object","properties":{"approval_ids":{"type":"array","items":{"type":"string"},"description":"需要等待的审批单 ID"}},"additionalProperties":false}`),
}

func (l *loop) waitCall(call conversation.ToolCall) (callResult, bool) {
	var in struct {
		ApprovalIDs []string `json:"approval_ids"`
	}
	if err := json.Unmarshal(call.Arguments, &in); err != nil {
		return callResult{result: errorResult(call, fmt.Errorf("invalid arguments: %w", err))}, true
	}
	return callResult{
		result: run.ToolResult{ToolCallID: call.ID, Name: call.Name, Content: `{"status":"waiting"}`},
		wait:   &waitRequest{ids: in.ApprovalIDs},
	}, false
}

// markBlocking 把 wait_for_approvals 声明依赖的待审项标记为阻塞。
func (l *loop) markBlocking(w waitRequest) {
	for i := range l.pending {
		p := &l.pending[i]
		if len(w.ids) == 0 || slices.ContainsFunc(p.ApprovalIDs, func(id string) bool { return slices.Contains(w.ids, id) }) {
			p.Blocking = true
		}
	}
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
