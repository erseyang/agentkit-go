// Package run 定义执行上下文：Run 聚合、状态机、共享预算与领域事件。
package run

import (
	"context"
	"errors"
	"fmt"
	"time"

	"go.qbxhub.com/agentkit-go/domain/conversation"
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
	SessionVersion int64              `json:"session_version"`
	Step           int                `json:"step"`
	Usage          conversation.Usage `json:"usage"`
	BudgetUsed     Budget             `json:"budget_used"`
	// Pending 是尚未拿到真实结果的工具调用（Sync 审批或挂起的子 Agent）。
	Pending []PendingCall `json:"pending,omitempty"`
	// Awaiting 是恢复前必须全部决策完的审批单。
	Awaiting []string `json:"awaiting,omitempty"`
	// UntrustedSources 记录本次运行中返回过不可信数据的工具，用于审批触发链路展示。
	UntrustedSources []string `json:"untrusted_sources,omitempty"`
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

// RunRepository 是 Run 聚合的仓储端口。实现必须返回副本，避免调用方共享内部状态。
type RunRepository interface {
	// Create 保存新运行；ID 已存在时返回 ErrAlreadyExists。
	Create(ctx context.Context, r *Run) error
	Get(ctx context.Context, id string) (*Run, error)
	// Save 以 expectedVersion 做 CAS 写入：存储中的版本必须等于 expectedVersion，
	// 不符时返回 ErrVersionConflict。版本号由聚合方法推进。
	Save(ctx context.Context, r *Run, expectedVersion int64) error
	// ClaimForResume 原子地把 waiting 状态、版本为 expectedVersion 的 Run 抢占为 running
	// 并返回抢占后的副本。只有一个调用者能成功，其余返回 ErrVersionConflict。
	ClaimForResume(ctx context.Context, id string, expectedVersion int64) (*Run, error)
}
