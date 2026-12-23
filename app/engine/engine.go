// Package engine 编排运行实体的完整生命周期：
//
//   - Start / Stream / Subscribe：运行与连接解耦，事件写入 EventSink 按序号续读，内置心跳；
//   - 审批：Decide（Async 批准即执行、Sync 记录决策），Resume（CAS 抢占、Principal 还原、
//     改参复核、BeforeResume 钩子、TTL 过期），Cancel；
//   - 会话：按 Turn 追加、乐观锁、存在挂起运行时拒绝新运行；
//   - 子 Agent：SubAgentTool 把一个 Engine 挂成父 Agent 的工具，共享预算、身份与存储，
//     子运行挂起时向父运行返回占位结果，父运行恢复时一并恢复；
//   - 租约（存储支持时）：执行期间定时续租，据此跨实例取消，并由 RecoverInterrupted
//     把执行方失联的运行标为中断。
//
// 领域事件经 app/projection 统一投影到事件流、审计与观测。
package engine

import (
	"context"
	"encoding/json"
	"errors"
	"sync"
	"time"

	"go.qbxhub.com/agentkit-go/app/projection"
	"go.qbxhub.com/agentkit-go/app/runner"
	"go.qbxhub.com/agentkit-go/core/approval"
	"go.qbxhub.com/agentkit-go/core/conversation"
	"go.qbxhub.com/agentkit-go/core/run"
	"go.qbxhub.com/agentkit-go/port"
)

const (
	defaultRunTimeout = 10 * time.Minute
	defaultHeartbeat  = 15 * time.Second
)

var (
	// ErrRunNotWaiting 表示运行不在 waiting 状态，无法恢复。
	ErrRunNotWaiting = errors.New("engine: run is not waiting")
	// ErrApprovalsPending 表示运行等待的审批单尚未全部决策。
	ErrApprovalsPending = errors.New("engine: approvals still pending")
	// ErrRunExpired 表示运行等待的审批单全部过期，运行已置为 expired。
	ErrRunExpired = errors.New("engine: run expired")
	// ErrResumeConflict 表示运行已被其他调用者抢占恢复。
	ErrResumeConflict = errors.New("engine: run already claimed by another resumer")
	// ErrSessionWaiting 表示会话上有挂起等待审批的运行，默认拒绝新运行。
	ErrSessionWaiting = errors.New("engine: session has a run waiting for approval")
	// ErrRunNotLocal 表示运行正在其他实例上执行，且存储不支持跨实例取消。
	ErrRunNotLocal = errors.New("engine: run is executing on another instance")
	// ErrRunFinished 表示运行已结束。
	ErrRunFinished = errors.New("engine: run already finished")
	// ErrInvalidModifiedArgs 表示审批人修改的参数不符合工具 Schema。
	ErrInvalidModifiedArgs = errors.New("engine: modified arguments are invalid")
	// ErrUnknownAgent 表示找不到审批单所属的 Agent（Async 审批批准后无法执行）。
	ErrUnknownAgent = errors.New("engine: approval owner agent not found")
)

// Stores 是运行所需的仓储与事件流。子 Agent 运行沿用父运行的 Stores。
type Stores struct {
	Runs      run.Repository
	Approvals approval.Repository
	Sessions  conversation.SessionRepository // 可选：为空时不支持 SessionID
	Events    run.EventSink
}

// FillMemoryDefaults 把未设置的仓储与事件流补成进程内存实现。
func (s *Stores) FillMemoryDefaults() {
	if s.Runs == nil {
		s.Runs = run.NewMemoryRepository()
	}
	if s.Approvals == nil {
		s.Approvals = approval.NewMemoryRepository()
	}
	if s.Sessions == nil {
		s.Sessions = conversation.NewMemorySessionRepository()
	}
	if s.Events == nil {
		s.Events = run.NewMemoryEventSink()
	}
}

// BeforeResumeInfo 是 BeforeResume 钩子的入参。
type BeforeResumeInfo struct {
	Approval  *approval.Approval
	Principal run.Principal // 原始发起人
}

// BeforeResumeFunc 在已批准的调用真正执行前被调用，用于校验外部数据时效
// （防止等待审批期间底层状态变化导致 TOCTOU）。返回错误则放弃执行，错误会告知模型。
type BeforeResumeFunc func(ctx context.Context, info BeforeResumeInfo) error

// Config 是 Engine 的配置。
type Config struct {
	Runner       *runner.Runner // 必填
	Stores       Stores         // Runs / Approvals / Events 必填
	Observer     port.Observer
	Audit        port.AuditLogger
	Redactor     port.Redactor
	Codec        port.PrincipalCodec // 默认 JSON 编码
	Admission    port.AdmissionController
	BeforeResume BeforeResumeFunc
	// RunTimeout 是后台运行（Start / Resume）的超时，默认 10 分钟。
	RunTimeout time.Duration
	// Heartbeat 是 Subscribe 空闲时的心跳间隔，默认 15 秒。
	Heartbeat time.Duration
	// Lease 控制执行期间的租约与跨实例取消的延迟。
	Lease LeaseConfig
	// SubAgentProgress 把子 Agent 的进度事件转发到根运行，只在根运行的 Agent 上生效。
	SubAgentProgress bool
	// AllowRunsWhileWaiting 允许会话在有挂起运行时继续发起新运行。
	AllowRunsWhileWaiting bool
}

// Engine 是一个 Agent 的运行编排器。无请求级状态，可并发复用。
type Engine struct {
	cfg  Config
	name string

	mu     sync.Mutex
	active map[string]*activeRun // 本实例上正在执行的根运行
	wg     sync.WaitGroup
}

type activeRun struct {
	cancel context.CancelFunc
}

// New 创建 Engine。
func New(cfg Config) (*Engine, error) {
	if cfg.Runner == nil {
		return nil, errors.New("engine: runner is required")
	}
	if cfg.Stores.Runs == nil || cfg.Stores.Approvals == nil || cfg.Stores.Events == nil {
		return nil, errors.New("engine: Runs, Approvals and Events stores are required")
	}
	if cfg.Codec == nil {
		cfg.Codec = JSONPrincipalCodec{}
	}
	if cfg.RunTimeout <= 0 {
		cfg.RunTimeout = defaultRunTimeout
	}
	if cfg.Heartbeat <= 0 {
		cfg.Heartbeat = defaultHeartbeat
	}
	var err error
	if cfg.Lease, err = cfg.Lease.withDefaults(); err != nil {
		return nil, err
	}
	return &Engine{cfg: cfg, name: cfg.Runner.Config().Name, active: map[string]*activeRun{}}, nil
}

// Name 返回 Agent 名称。
func (e *Engine) Name() string { return e.name }

// Runner 返回底层 Runner。
func (e *Engine) Runner() *runner.Runner { return e.cfg.Runner }

// GetRun 读取运行（默认存储）。
func (e *Engine) GetRun(ctx context.Context, id string) (*run.Run, error) {
	return e.cfg.Stores.Runs.Get(ctx, id)
}

// GetApproval 读取审批单。
func (e *Engine) GetApproval(ctx context.Context, id string) (*approval.Approval, error) {
	return e.cfg.Stores.Approvals.Get(ctx, id)
}

// ListApprovals 列出某运行（含其子运行）的审批单。
func (e *Engine) ListApprovals(ctx context.Context, runID string) ([]*approval.Approval, error) {
	return e.cfg.Stores.Approvals.ListByRun(ctx, runID)
}

// Shutdown 等待本实例上的后台运行结束；ctx 结束时取消剩余运行并等待其退出。
func (e *Engine) Shutdown(ctx context.Context) error {
	done := make(chan struct{})
	go func() {
		e.wg.Wait()
		close(done)
	}()
	select {
	case <-done:
		return nil
	case <-ctx.Done():
		e.mu.Lock()
		for _, a := range e.active {
			a.cancel()
		}
		e.mu.Unlock()
		<-done
		return ctx.Err()
	}
}

// JSONPrincipalCodec 以明文 JSON 编码发起人身份。需要防篡改时请实现带签名 / 加密的 PrincipalCodec。
type JSONPrincipalCodec struct{}

// Encode 实现 port.PrincipalCodec。
func (JSONPrincipalCodec) Encode(p run.Principal) ([]byte, error) { return json.Marshal(p) }

// Decode 实现 port.PrincipalCodec。
func (JSONPrincipalCodec) Decode(b []byte) (run.Principal, error) {
	var p run.Principal
	if len(b) == 0 {
		return p, nil
	}
	err := json.Unmarshal(b, &p)
	return p, err
}

// RunError 是从事件流还原的运行失败错误，支持 errors.Is 匹配常见原因。
type RunError struct {
	Code    string
	Message string
}

func (e *RunError) Error() string { return e.Message }

// Is 让 errors.Is(err, run.ErrBudgetExceeded) 等判断在断线续读时依然成立。
func (e *RunError) Is(target error) bool {
	switch e.Code {
	case run.CodeBudgetExceeded:
		return target == run.ErrBudgetExceeded
	case run.CodeCanceled:
		return target == context.Canceled
	case run.CodeTimeout:
		return target == context.DeadlineExceeded
	case run.CodeSessionConflict:
		return target == conversation.ErrVersionConflict
	case run.CodeInterrupted:
		return target == run.ErrInterrupted
	case run.CodeEventStore:
		return target == run.ErrEventStore
	}
	return false
}

func errorCode(err error) string {
	switch {
	case errors.Is(err, run.ErrInterrupted):
		return run.CodeInterrupted
	case errors.Is(err, run.ErrEventStore):
		return run.CodeEventStore
	case errors.Is(err, run.ErrBudgetExceeded):
		return run.CodeBudgetExceeded
	case errors.Is(err, context.Canceled):
		return run.CodeCanceled
	case errors.Is(err, context.DeadlineExceeded):
		return run.CodeTimeout
	case errors.Is(err, conversation.ErrVersionConflict):
		return run.CodeSessionConflict
	}
	return ""
}

// projector 创建写入 runID 事件流的投影器。
func (e *Engine) projector(stores Stores, runID string, p run.Principal) *projection.Projector {
	return &projection.Projector{
		Sink:      stores.Events,
		Observer:  e.cfg.Observer,
		Audit:     e.cfg.Audit,
		Redactor:  e.cfg.Redactor,
		Principal: p,
		RunID:     runID,
		Agent:     e.name,
	}
}

// saveRetryDelays 是保存运行状态失败后的重试间隔。状态丢失会让运行停在错误的状态，
// 值得为短暂的存储故障多等一会儿。
var saveRetryDelays = []time.Duration{50 * time.Millisecond, 200 * time.Millisecond, 800 * time.Millisecond}

// updateRun 以 CAS 方式修改并保存运行。只有保存成功才更新 r，失败后可以在原状态上另作处理。
// 存储故障会重试；版本冲突与运行不存在不重试。
func updateRun(ctx context.Context, repo run.Repository, r *run.Run, mutate func(*run.Run) error) error {
	next, expected := *r, r.Version
	if err := mutate(&next); err != nil {
		return err
	}
	if next.Version == expected {
		next.Version++
	}
	next.UpdatedAt = time.Now()
	ctx = context.WithoutCancel(ctx)

	err := repo.Save(ctx, &next, expected)
	for _, d := range saveRetryDelays {
		if err == nil || errors.Is(err, run.ErrVersionConflict) || errors.Is(err, run.ErrNotFound) {
			break
		}
		time.Sleep(d)
		err = repo.Save(ctx, &next, expected)
		if errors.Is(err, run.ErrVersionConflict) {
			// 前一次写入可能已生效，只是没有收到确认。
			cur, gerr := repo.Get(ctx, r.ID)
			if gerr == nil && cur.Version == next.Version && cur.Status == next.Status && cur.UpdatedAt.Equal(next.UpdatedAt) {
				err = nil
			}
		}
	}
	if err == nil {
		*r = next
	}
	return err
}
