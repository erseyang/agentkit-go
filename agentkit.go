// Package agentkit 是面向 Go 服务端的通用 AI Agent 开发框架门面。
//
// 调用方只需导入本包（以及所需的 adapter），内部的 domain / port / app 分层
// 通过类型别名重导出，见 alias.go。
package agentkit

import (
	"context"
	"errors"
	"iter"

	"go.qbxhub.com/agentkit-go/app/runner"
	"go.qbxhub.com/agentkit-go/domain/conversation"
)

// ErrNotImplemented 表示该能力属于后续里程碑，尚未实现。
var ErrNotImplemented = errors.New("agentkit: not implemented yet")

// Agent 是无状态的 Agent 单例，可被多个请求并发复用。
type Agent struct {
	name   string
	runner *runner.Runner
}

type options struct {
	cfg runner.Config
}

// Option 配置 Agent。
type Option func(*options)

// WithLLM 设置模型（必填）。
func WithLLM(llm LLM) Option { return func(o *options) { o.cfg.LLM = llm } }

// WithModel 覆盖请求中的模型名（为空时使用适配器默认模型）。
func WithModel(model string) Option { return func(o *options) { o.cfg.Model = model } }

// WithSystemPrompt 设置静态系统提示词（保持稳定以命中 KV-Cache）。
func WithSystemPrompt(p string) Option { return func(o *options) { o.cfg.SystemPrompt = p } }

// WithTools 追加工具。
func WithTools(tools ...Tool) Option {
	return func(o *options) { o.cfg.Tools = append(o.cfg.Tools, tools...) }
}

// WithBudget 设置每次运行的共享预算。
func WithBudget(b Budget) Option { return func(o *options) { o.cfg.Budget = b } }

// WithPolicy 设置权限风控引擎。
func WithPolicy(p PolicyEngine) Option { return func(o *options) { o.cfg.Policy = p } }

// WithObserver 设置观测器（如 adapter/slogobs）。
func WithObserver(obs Observer) Option { return func(o *options) { o.cfg.Observer = obs } }

// WithMaxParallelTools 设置单步内工具并发上限。
func WithMaxParallelTools(n int) Option { return func(o *options) { o.cfg.MaxParallelTools = n } }

// New 创建 Agent。
func New(name string, opts ...Option) (*Agent, error) {
	o := &options{cfg: runner.Config{Name: name}}
	for _, opt := range opts {
		opt(o)
	}
	r, err := runner.New(o.cfg)
	if err != nil {
		return nil, err
	}
	return &Agent{name: name, runner: r}, nil
}

// Name 返回 Agent 名称。
func (a *Agent) Name() string { return a.name }

// RunRequest 是一次运行请求。
type RunRequest struct {
	SessionID string
	Input     string        // 本轮文本输入
	Parts     []ContentPart // 本轮多模态输入（与 Input 二选一或并用）
	History   []Message     // M1：由调用方传入历史；M2 起可由 SessionRepository 加载
	Principal Principal
}

func (r RunRequest) messages() []Message {
	msgs := append([]Message(nil), r.History...)
	parts := append([]ContentPart(nil), r.Parts...)
	if r.Input != "" {
		parts = append([]ContentPart{conversation.TextPart(r.Input)}, parts...)
	}
	if len(parts) > 0 {
		msgs = append(msgs, Message{Role: conversation.RoleUser, Parts: parts})
	}
	return msgs
}

// RunStream 流式执行并推送事件。消费端可随时 break，资源会被完整释放。
//
// M1 中事件直接来自当前请求的执行；M2 起等价于 Start + Subscribe。
func (a *Agent) RunStream(ctx context.Context, req RunRequest) iter.Seq2[StreamEvent, error] {
	return a.runner.Stream(ctx, runner.Request{Messages: req.messages(), Principal: req.Principal})
}

// Result 是一次阻塞运行的结果。
type Result struct {
	RunID   string
	Message Message
	Usage   Usage
}

// Text 返回最终回复文本。
func (r *Result) Text() string { return r.Message.Text() }

// Run 阻塞执行直到完成。
func (a *Agent) Run(ctx context.Context, req RunRequest) (*Result, error) {
	return collect(a.RunStream(ctx, req))
}

func collect(events iter.Seq2[StreamEvent, error]) (*Result, error) {
	for ev, err := range events {
		if err != nil {
			return nil, err
		}
		if ev.Type == EventRunCompleted {
			res := &Result{RunID: ev.RunID}
			if ev.Message != nil {
				res.Message = *ev.Message
			}
			if ev.Usage != nil {
				res.Usage = *ev.Usage
			}
			return res, nil
		}
	}
	return nil, errors.New("agentkit: run ended without completion")
}

// Start 在后台启动运行并立即返回 runID（M2）。
func (a *Agent) Start(ctx context.Context, req RunRequest) (string, error) {
	return "", ErrNotImplemented
}

// Subscribe 从 afterSeq 之后续读运行事件（M2）。
func (a *Agent) Subscribe(ctx context.Context, runID string, afterSeq uint64) iter.Seq2[StreamEvent, error] {
	return func(yield func(StreamEvent, error) bool) { yield(StreamEvent{}, ErrNotImplemented) }
}

// Resume 在审批决策后恢复挂起的运行（M2）。
func (a *Agent) Resume(ctx context.Context, approvalID string, d Decision) error {
	return ErrNotImplemented
}
