// Package agentkit 是面向 Go 服务端的通用 AI Agent 开发框架门面。
//
// 调用方只需导入本包（以及所需的 adapter），内部的 core（run / approval / conversation 等）/ port / app 分层
// 通过类型别名重导出，见 alias.go。
//
// 运行实体默认保存在进程内存（各业务包的 Memory* 实现），开箱即用；需要重启后恢复或多副本
// 部署时用 WithStores 换成持久化存储（如 contrib/sqlstore），同一棵主从 Agent 树应使用同一组存储。
package agentkit

import (
	"context"
	"errors"
	"iter"
	"time"

	"go.qbxhub.com/agentkit-go/app/engine"
	"go.qbxhub.com/agentkit-go/app/runner"
	"go.qbxhub.com/agentkit-go/core/conversation"
	"go.qbxhub.com/agentkit-go/core/run"
)

// Agent 是无状态的 Agent 单例，可被多个请求并发复用。
type Agent struct {
	name   string
	runner *runner.Runner
	engine *engine.Engine
}

type options struct {
	deltaWindow time.Duration
	cfg         runner.Config
	eng         engine.Config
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

// WithBudget 设置每次运行的共享预算（子 Agent 共用父运行的预算）。
func WithBudget(b Budget) Option { return func(o *options) { o.cfg.Budget = b } }

// WithPolicy 设置权限风控引擎。设置后模型可使用内置的 wait_for_approvals 工具。
func WithPolicy(p PolicyEngine) Option { return func(o *options) { o.cfg.Policy = p } }

// WithObserver 设置观测器（如 adapter/slogobs）。需要多个时用 MultiObserver 组合。
func WithObserver(obs Observer) Option { return func(o *options) { o.eng.Observer = obs } }

// MultiObserver 把事件依次分发给多个观测器（nil 会被跳过）。
func MultiObserver(obs ...Observer) Observer {
	var list multiObserver
	for _, o := range obs {
		if o != nil {
			list = append(list, o)
		}
	}
	return list
}

type multiObserver []Observer

func (m multiObserver) OnEvent(ctx context.Context, ev StreamEvent) {
	for _, o := range m {
		o.OnEvent(ctx, ev)
	}
}

// WithMaxParallelTools 设置单步内工具并发上限。
func WithMaxParallelTools(n int) Option { return func(o *options) { o.cfg.MaxParallelTools = n } }

// Stores 是运行实体的存储。字段为空时使用内存实现。
type Stores = engine.Stores

// WithDeltaMerging 把时间窗口内连续的 text_delta / reasoning_delta 合并成一条再写入事件流，
// 减少持久化存储的写入次数，如 100 * time.Millisecond。代价是流式输出最多延迟一个窗口。
// 默认（window <= 0）关闭，逐条写入。
//
// 其他事件写入前会先写出已合并的内容，顺序不变。Observer 仍实时收到每个增量，但此时增量
// 尚未写入，其 Seq 为 0。
func WithDeltaMerging(window time.Duration) Option {
	return func(o *options) { o.deltaWindow = window }
}

// WithStores 设置运行、审批、会话与事件存储（为空的字段使用内存实现）。
func WithStores(s Stores) Option { return func(o *options) { o.eng.Stores = s } }

// WithAuditLogger 设置审计日志；审计内容经 Redactor 脱敏（默认屏蔽常见凭证字段）。
func WithAuditLogger(l AuditLogger) Option { return func(o *options) { o.eng.Audit = l } }

// WithRedactor 设置审计脱敏器。
func WithRedactor(r Redactor) Option { return func(o *options) { o.eng.Redactor = r } }

// WithPrincipalCodec 设置发起人身份的编码方式（如签名 / 加密），默认明文 JSON。
func WithPrincipalCodec(c PrincipalCodec) Option { return func(o *options) { o.eng.Codec = c } }

// WithAdmission 设置运行准入控制（并发配额、限流）。
func WithAdmission(a AdmissionController) Option { return func(o *options) { o.eng.Admission = a } }

// WithApprovalTTL 设置审批单有效期（默认 24 小时）。
func WithApprovalTTL(d time.Duration) Option { return func(o *options) { o.cfg.ApprovalTTL = d } }

// WithBeforeResume 设置批准后、执行前的校验钩子，用于确认等待期间外部数据没有变化。
func WithBeforeResume(f func(ctx context.Context, info BeforeResumeInfo) error) Option {
	return func(o *options) { o.eng.BeforeResume = f }
}

// WithRunTimeout 设置后台运行（Start / Resume）的超时，默认 10 分钟。
func WithRunTimeout(d time.Duration) Option { return func(o *options) { o.eng.RunTimeout = d } }

// WithHeartbeat 设置 Subscribe 的心跳间隔，默认 15 秒。
func WithHeartbeat(d time.Duration) Option { return func(o *options) { o.eng.Heartbeat = d } }

// WithLease 设置执行期间的租约，仅在存储支持时生效（内存存储与 contrib/sqlstore 均支持）。
//
// ttl 是有效期（默认 30 秒）：执行方失联超过它，运行才会被 RecoverInterrupted 视为中断。
// interval 是续租间隔（默认 3 秒），也是跨实例取消的延迟上限；每个执行中的运行每隔 interval
// 写一次存储。传 0 使用默认值；ttl 至少为 interval 的两倍。子 Agent 沿用主控的设置。
func WithLease(ttl, interval time.Duration) Option {
	return func(o *options) { o.eng.Lease = engine.LeaseConfig{TTL: ttl, Interval: interval} }
}

// WithSkills 挂载领域技能。目录（名称 + 描述）常驻系统提示，运行开始时锁定版本，
// 模型通过内置 load_skill 工具按需读取正文。
func WithSkills(p SkillProvider) Option { return func(o *options) { o.cfg.Skills = p } }

// WithRuntimeContext 设置每轮注入的动态信息（时间、登录人等）。它作为
// <runtime_context> 放进本轮用户消息，不改变系统提示前缀，对 KV-Cache 友好。
func WithRuntimeContext(f func(ctx context.Context, p Principal) string) Option {
	return func(o *options) { o.cfg.RuntimeContext = f }
}

// WithContextConfig 设置上下文压缩与工具输出截断。ContextWindow 为 0 时不压缩。
func WithContextConfig(c ContextConfig) Option { return func(o *options) { o.cfg.Context = c } }

// WithKnowledge 启用检索增强（RAG）。默认提供内置 knowledge_search 工具由模型按需检索；
// Mode 为 RetrieveAuto / RetrieveBoth 时每次新运行先用用户输入检索一次。
// 资料作为不可信数据交给模型，检索记录写入事件流与审计。
func WithKnowledge(k KnowledgeConfig) Option { return func(o *options) { o.cfg.Knowledge = &k } }

// WithSubAgentProgress 把子 Agent（含更深层的）的进度事件转发到根运行的事件流：
// run_started、run_resumed、tool_call、tool_result、step_completed 与没有命中的
// knowledge_retrieved。默认关闭，只在直接发起运行的 Agent 上设置才生效。
//
// 转发的事件带 ChildRunID，Agent 为子 Agent 名称。文本增量、用量与结束事件不转发，
// 需要时用 ChildRunID 调用 Subscribe。审批与引用事件始终转发，不受此选项影响。
func WithSubAgentProgress() Option {
	return func(o *options) { o.eng.SubAgentProgress = true }
}

// WithAllowRunsWhileWaiting 允许会话在有运行挂起等待审批时继续发起新运行（默认拒绝）。
func WithAllowRunsWhileWaiting() Option {
	return func(o *options) { o.eng.AllowRunsWhileWaiting = true }
}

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
	s := &o.eng.Stores
	s.FillMemoryDefaults()
	s.Events = run.MergeDeltas(s.Events, o.deltaWindow)
	o.eng.Runner = r
	e, err := engine.New(o.eng)
	if err != nil {
		return nil, err
	}
	return &Agent{name: name, runner: r, engine: e}, nil
}

// Name 返回 Agent 名称。
func (a *Agent) Name() string { return a.name }

// AsSubAgentTool 把子 Agent 挂成主控 Agent 的工具（工具名为子 Agent 名称）。
//
// 子 Agent 拥有独立上下文，只接收任务说明并返回最终结论；它与主控共享预算、
// 发起人身份与存储。子 Agent 触发 Sync 审批时向主控返回 pending_approval 占位结果，
// 兄弟子 Agent 照常执行；主控恢复时一并恢复子运行。
func AsSubAgentTool(child *Agent, description string) Tool {
	return child.engine.AsTool(child.name, description)
}

// RunRequest 是一次运行请求。
type RunRequest struct {
	// SessionID 非空时从会话加载历史，完成后把本轮作为一个 Turn 追加（乐观锁）。
	SessionID string
	Input     string        // 本轮文本输入
	Parts     []ContentPart // 本轮多模态输入（与 Input 二选一或并用）
	// History 由调用方自行维护的历史；与 SessionID 互斥。
	History   []Message
	Principal Principal
}

func (r RunRequest) input() []Message {
	parts := append([]ContentPart(nil), r.Parts...)
	if r.Input != "" {
		parts = append([]ContentPart{conversation.TextPart(r.Input)}, parts...)
	}
	if len(parts) == 0 {
		return nil
	}
	return []Message{{Role: conversation.RoleUser, Parts: parts}}
}

func (r RunRequest) start() engine.StartRequest {
	return engine.StartRequest{SessionID: r.SessionID, History: r.History, Input: r.input(), Principal: r.Principal}
}

// RunStream 流式执行并推送事件，运行与 ctx 绑定：消费端 break 或 ctx 取消时运行被取消，
// 资源完整释放。挂起等待审批时以 run_waiting 事件结束。
//
// 失败时最后一个事件为 run_failed 并携带原始错误（可用 errors.Is 判断）。
func (a *Agent) RunStream(ctx context.Context, req RunRequest) iter.Seq2[StreamEvent, error] {
	return a.engine.Stream(ctx, req.start())
}

// Start 在后台启动运行并立即返回 runID；运行不随 ctx 取消（受 WithRunTimeout 限制）。
// 用 Subscribe 读取事件，断线后从最后收到的 Seq 续读。
func (a *Agent) Start(ctx context.Context, req RunRequest) (string, error) {
	return a.engine.Start(ctx, req.start())
}

// Subscribe 读取 runID 在 afterSeq 之后的事件，直到运行完成、失败、挂起、取消或过期；
// 空闲时每 15 秒推送一个 heartbeat 事件。挂起的运行恢复后，从 run_waiting 的 Seq 再次订阅。
func (a *Agent) Subscribe(ctx context.Context, runID string, afterSeq uint64) iter.Seq2[StreamEvent, error] {
	return a.engine.Subscribe(ctx, runID, afterSeq)
}

// Decide 对审批单做出决策。Async 审批批准后立即以发起人身份执行工具；
// Sync 审批只记录决策，全部决策后调用 Resume 继续运行。
func (a *Agent) Decide(ctx context.Context, approvalID string, d Decision) (*Approval, error) {
	return a.engine.Decide(ctx, approvalID, d)
}

// Resume 在后台恢复挂起的运行，事件续写在原事件流上。
func (a *Agent) Resume(ctx context.Context, runID string) error {
	return a.engine.Resume(ctx, runID)
}

// ResumeStream 恢复挂起的运行并推送后续事件，与 ctx 绑定（同 RunStream）。
func (a *Agent) ResumeStream(ctx context.Context, runID string) iter.Seq2[StreamEvent, error] {
	return a.engine.ResumeStream(ctx, runID)
}

// Cancel 取消运行。本实例上执行中的运行立即中断，挂起中的直接取消；其他实例上执行中的运行
// 由执行方在下一次续租时停止（见 WithLease），存储不支持租约时返回 ErrRunNotLocal。
// 返回 nil 表示已取消或已发出请求，是否停止以事件流中的结束事件为准。
func (a *Agent) Cancel(ctx context.Context, runID string) error { return a.engine.Cancel(ctx, runID) }

// RecoverInterrupted 把执行方已失联（如进程崩溃）的运行标为 failed，错误代码为
// interrupted（可用 errors.Is(err, ErrRunInterrupted) 判断），并写入结束事件、清除会话的等待标记，使会话可以继续使用。返回处理的
// 运行 ID。不会自动重跑，因为工具可能已经执行过。
//
// 框架不会自动调用：请在启动时和运行期间定期调用（如每 30 秒）。它处理存储中的全部运行，
// 不限于本 Agent 的，每组存储有一个调用者即可；多个实例同时调用也是安全的。
// 存储不支持租约时返回 ErrLeaseUnsupported。
func (a *Agent) RecoverInterrupted(ctx context.Context) ([]string, error) {
	return a.engine.RecoverInterrupted(ctx)
}

// GetRun 读取运行记录。
func (a *Agent) GetRun(ctx context.Context, runID string) (*RunRecord, error) {
	return a.engine.GetRun(ctx, runID)
}

// GetApproval 读取审批单。
func (a *Agent) GetApproval(ctx context.Context, id string) (*Approval, error) {
	return a.engine.GetApproval(ctx, id)
}

// ListApprovals 列出运行（含其子 Agent 运行）的审批单。
func (a *Agent) ListApprovals(ctx context.Context, runID string) ([]*Approval, error) {
	return a.engine.ListApprovals(ctx, runID)
}

// Shutdown 等待本实例上的后台运行结束；ctx 到期时取消剩余运行。
func (a *Agent) Shutdown(ctx context.Context) error { return a.engine.Shutdown(ctx) }

// Result 是一次阻塞运行的结果。
type Result struct {
	RunID string
	// Status 为 completed，或挂起时为 waiting（此时 Message 是阶段性结论）；
	// 与 error 一起返回时为 failed / cancelled / expired。
	Status  RunStatus
	Message Message
	// Usage 是本运行自身的累计用量，TotalUsage 另含全部子 Agent 运行。挂起恢复后都会
	// 继续累加，同一 RunID 以最后一次的结果为准，不要相加。
	Usage      Usage
	TotalUsage Usage
	// ApprovalIDs 是挂起时恢复前必须决策的审批单。
	ApprovalIDs []string
	// References 是本次运行（含子 Agent）检索到的全部片段与工具附带的引用，Index 对应回答中的 [编号]。
	References []RetrievedRef
}

// Text 返回最终回复文本。
func (r *Result) Text() string { return r.Message.Text() }

// Run 阻塞执行直到完成或挂起。运行开始后失败或被取消时，返回 error 的同时
// 也返回 Result，其中有 RunID、Status 与已消耗的用量；没能开始时 Result 为 nil。
func (a *Agent) Run(ctx context.Context, req RunRequest) (*Result, error) {
	return collect(a.RunStream(ctx, req))
}

// ResumeRun 阻塞恢复挂起的运行，直到完成或再次挂起。失败时的返回值同 Run。
func (a *Agent) ResumeRun(ctx context.Context, runID string) (*Result, error) {
	return collect(a.ResumeStream(ctx, runID))
}

func collect(events iter.Seq2[StreamEvent, error]) (*Result, error) {
	for ev, err := range events {
		res := &Result{RunID: ev.RunID, ApprovalIDs: ev.ApprovalIDs, References: ev.References}
		switch ev.Type {
		case EventRunCompleted:
			res.Status = run.StatusCompleted
		case EventRunWaiting:
			res.Status = run.StatusWaiting
		case EventRunFailed:
			res.Status = run.StatusFailed
		case EventRunCancelled:
			res.Status = run.StatusCancelled
			if err == nil {
				err = context.Canceled
			}
		case EventRunExpired:
			res.Status = run.StatusExpired
			if err == nil {
				err = ErrRunExpired
			}
		default:
			if err != nil {
				return nil, err
			}
			continue
		}
		if ev.Message != nil {
			res.Message = *ev.Message
		}
		if ev.Usage != nil {
			res.Usage = *ev.Usage
		}
		if ev.TotalUsage != nil {
			res.TotalUsage = *ev.TotalUsage
		}
		return res, err
	}
	return nil, errors.New("agentkit: run ended without completion")
}
