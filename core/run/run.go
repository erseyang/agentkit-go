// Package run 定义执行上下文：Run 聚合、状态机、共享预算与领域事件。
package run

import (
	"context"
	"errors"
	"fmt"
	"time"

	"go.qbxhub.com/agentkit-go/core/conversation"
)

// Status 是 Run 的生命周期状态。
type Status string

const (
	StatusRunning          Status = "running"
	StatusPartiallyWaiting Status = "partially_waiting"
	StatusWaiting          Status = "waiting"
	StatusCompleted        Status = "completed"
	StatusFailed           Status = "failed"
	StatusExpired          Status = "expired"
	StatusCancelled        Status = "cancelled"
)

// Terminal 报告状态是否为终态。
func (s Status) Terminal() bool {
	switch s {
	case StatusCompleted, StatusFailed, StatusExpired, StatusCancelled:
		return true
	}
	return false
}

var transitions = map[Status][]Status{
	StatusRunning:          {StatusPartiallyWaiting, StatusWaiting, StatusCompleted, StatusFailed, StatusCancelled},
	StatusPartiallyWaiting: {StatusRunning, StatusWaiting, StatusFailed, StatusCancelled},
	StatusWaiting:          {StatusRunning, StatusExpired, StatusCancelled},
}

// CanTransition 报告状态机是否允许 from → to。
func CanTransition(from, to Status) bool {
	for _, s := range transitions[from] {
		if s == to {
			return true
		}
	}
	return false
}

var (
	ErrInvalidTransition = errors.New("run: invalid status transition")
	ErrVersionConflict   = errors.New("run: version conflict")
	ErrNotFound          = errors.New("run: not found")
	ErrAlreadyExists     = errors.New("run: already exists")
)

// Principal 是发起人身份快照。恢复执行时按它还原权限，而非审批人身份。
type Principal struct {
	Subject string            `json:"subject"`
	Tenant  string            `json:"tenant,omitempty"`
	Roles   []string          `json:"roles,omitempty"`
	Attrs   map[string]string `json:"attrs,omitempty"`
}

type principalKey struct{}

// WithPrincipal 把发起人身份放进 ctx。框架在每次执行（含恢复与子 Agent）开始时设置，
// 工具、Retriever、LLM、摘要模型、SkillProvider、PolicyEngine 与 BeforeResume 据此做租户隔离与鉴权。
// 调用方传入的 ctx 已带有其他身份时会被运行的发起人覆盖。
func WithPrincipal(ctx context.Context, p Principal) context.Context {
	return context.WithValue(ctx, principalKey{}, p)
}

// PrincipalFrom 取出发起人身份。审批通过后的执行同样是发起人身份（而非审批人）。
func PrincipalFrom(ctx context.Context) (Principal, bool) {
	p, ok := ctx.Value(principalKey{}).(Principal)
	return p, ok
}

// Run 是单次后台运行的聚合根。Version 用于跨 Pod CAS 抢占。
//
// Principal 是经 PrincipalCodec 编码后的发起人身份快照（可签名 / 加密），
// 恢复执行时由它还原发起人权限。
type Run struct {
	ID          string      `json:"id"`
	ParentID    string      `json:"parent_id,omitempty"` // 子 Agent 运行的直接父运行
	RootID      string      `json:"root_id"`             // 调用树根运行；根运行时等于 ID
	SessionID   string      `json:"session_id,omitempty"`
	AgentName   string      `json:"agent_name"`
	Status      Status      `json:"status"`
	Version     int64       `json:"version"`
	Principal   []byte      `json:"principal,omitempty"`
	Checkpoint  *Checkpoint `json:"checkpoint,omitempty"`
	Error       string      `json:"error,omitempty"`
	CreatedAt   time.Time   `json:"created_at"`
	UpdatedAt   time.Time   `json:"updated_at"`
	FinalAnswer string      `json:"final_answer,omitempty"`
}

// Checkpoint 是挂起时保存的运行快照，恢复时据此继续推理。
type Checkpoint struct {
	// Messages 是到挂起为止的完整对话（不含 SystemPrompt）。
	Messages []conversation.Message `json:"messages"`
	// TurnStart 是本轮在 Messages 中的起始下标，完成时从这里切出 Turn 写入会话。
	TurnStart int `json:"turn_start"`
	// SessionVersion 是会话乐观锁版本。
	SessionVersion int64 `json:"session_version"`
	Step           int   `json:"step"`
	// Usage 是本运行自身到挂起为止的累计用量，恢复后在此基础上继续累加。
	Usage conversation.Usage `json:"usage"`
	// ChildUsage 是全部后代子运行到此为止的累计用量（含仍挂起的子运行已消耗的部分）。
	// 子运行恢复后只补记新增部分。
	ChildUsage conversation.Usage `json:"child_usage"`
	BudgetUsed Budget             `json:"budget_used"`
	// Pending 是尚未拿到真实结果的工具调用（Sync 审批或挂起的子 Agent）。
	Pending []PendingCall `json:"pending,omitempty"`
	// Awaiting 是恢复前必须全部决策完的审批单。
	Awaiting []string `json:"awaiting,omitempty"`
	// UntrustedSources 记录本次运行中返回过不可信数据的工具，用于审批触发链路展示。
	UntrustedSources []string `json:"untrusted_sources,omitempty"`

	// Skills 是运行开始时锁定的 Skill 目录快照（恢复后保持不变，保证前缀稳定）。
	Skills []SkillRef `json:"skills,omitempty"`
	// TurnBounds 是 Messages[:TurnStart] 中各历史轮次的起始下标（升序，首项为 0）。
	TurnBounds []int `json:"turn_bounds,omitempty"`
	// Summary 是早期轮次的结构化摘要，组装时置于历史之前。
	Summary string `json:"summary,omitempty"`
	// CursorBase 是加载历史时会话的摘要游标；CompactedTurns 是本次运行并入摘要的
	// 历史轮次数。完成写回会话时游标推进为两者之和。
	CursorBase     int `json:"cursor_base,omitempty"`
	CompactedTurns int `json:"compacted_turns,omitempty"`
	// DroppedTurns 是本次运行裁剪掉、但不推进会话游标的轮次数。
	DroppedTurns int `json:"dropped_turns,omitempty"`
	// References 是调用树的引用表，恢复后编号据此继续累加。
	References []RetrievedRef `json:"references,omitempty"`
}

// SkillRef 是锁定的 Skill 目录项。
type SkillRef struct {
	Name        string `json:"name"`
	Version     string `json:"version"`
	Description string `json:"description"`
}

// PendingCall 是一个结果被延迟的工具调用。模型此前收到的是占位结果，
// 恢复时真实结果会以新消息回注。
type PendingCall struct {
	ToolCallID  string   `json:"tool_call_id"`
	ToolName    string   `json:"tool_name"`
	ApprovalIDs []string `json:"approval_ids"`
	// ChildRunID 非空表示这是一个挂起的子 Agent 运行。
	ChildRunID string `json:"child_run_id,omitempty"`
	// Blocking 表示主控声明后续推理依赖它（BlockOnApproval 或 wait_for_approvals）。
	Blocking bool `json:"blocking,omitempty"`
}

// TransitionTo 按状态机迁移状态并推进版本号。
func (r *Run) TransitionTo(to Status, now time.Time) error {
	if !CanTransition(r.Status, to) {
		return fmt.Errorf("%w: %s -> %s", ErrInvalidTransition, r.Status, to)
	}
	r.Status = to
	r.Version++
	r.UpdatedAt = now
	return nil
}

// Suspend 进入 waiting 并保存快照。
func (r *Run) Suspend(cp *Checkpoint, now time.Time) error {
	if err := r.TransitionTo(StatusWaiting, now); err != nil {
		return err
	}
	r.Checkpoint = cp
	return nil
}
