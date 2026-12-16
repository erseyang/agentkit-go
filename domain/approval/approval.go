// Package approval 定义审批上下文：Approval 聚合、Sync/Async 双模、预览载荷与 TTL。
package approval

import (
	"context"
	"encoding/json"
	"errors"
	"time"
)

// Mode 是审批模式。
type Mode string

const (
	// ModeAsync：后续推理不依赖执行结果，生成待审记录返回单号，Run 不挂起（默认推荐）。
	ModeAsync Mode = "async"
	// ModeSync：必须拿到执行结果才能继续，Run 挂起等待恢复。
	ModeSync Mode = "sync"
)

// Status 是审批单状态。
type Status string

const (
	StatusPending  Status = "pending"
	StatusApproved Status = "approved"
	StatusRejected Status = "rejected"
	StatusExpired  Status = "expired"
)

var (
	ErrAlreadyDecided  = errors.New("approval: already decided")
	ErrExpired         = errors.New("approval: expired")
	ErrVersionConflict = errors.New("approval: version conflict")
	ErrNotFound        = errors.New("approval: not found")
)

// Preview 是批量变更的结构化预览对比表。
type Preview struct {
	Summary string     `json:"summary"`
	Columns []string   `json:"columns,omitempty"`
	Rows    [][]string `json:"rows,omitempty"`
}

// Approval 是审批聚合根。
//
// 不变量：只能决策一次；超过 ExpiresAt 禁止决策；
// ModifiedArgs 必须由应用层重过 Schema 与 PolicyEngine.Evaluate 复核。
type Approval struct {
	ID           string          `json:"id"`
	RunID        string          `json:"run_id"`
	ToolCallID   string          `json:"tool_call_id"`
	ToolName     string          `json:"tool_name"`
	Mode         Mode            `json:"mode"`
	Status       Status          `json:"status"`
	Version      int64           `json:"version"`
	Args         json.RawMessage `json:"args"`
	ModifiedArgs json.RawMessage `json:"modified_args,omitempty"`
	Preview      *Preview        `json:"preview,omitempty"`
	TriggerChain []string        `json:"trigger_chain,omitempty"`
	Approver     string          `json:"approver,omitempty"`
	Reason       string          `json:"reason,omitempty"`
	CreatedAt    time.Time       `json:"created_at"`
	ExpiresAt    time.Time       `json:"expires_at"`
	DecidedAt    time.Time       `json:"decided_at,omitempty"`
}

// Decision 是审批人的决策。
type Decision struct {
	Approve      bool
	Approver     string
	Reason       string
	ModifiedArgs json.RawMessage
}

// Decide 应用一次决策。重复决策返回 ErrAlreadyDecided，过期返回 ErrExpired（并置为 expired）。
func (a *Approval) Decide(d Decision, now time.Time) error {
	if a.Status != StatusPending {
		return ErrAlreadyDecided
	}
	if !a.ExpiresAt.IsZero() && now.After(a.ExpiresAt) {
		a.Status = StatusExpired
		a.Version++
		return ErrExpired
	}
	if d.Approve {
		a.Status = StatusApproved
		a.ModifiedArgs = d.ModifiedArgs
	} else {
		a.Status = StatusRejected
	}
	a.Approver = d.Approver
	a.Reason = d.Reason
	a.DecidedAt = now
	a.Version++
	return nil
}

// EffectiveArgs 返回最终执行参数（人工修改优先）。
func (a *Approval) EffectiveArgs() json.RawMessage {
	if len(a.ModifiedArgs) > 0 {
		return a.ModifiedArgs
	}
	return a.Args
}

// ApprovalRepository 是 Approval 聚合的仓储端口。
type ApprovalRepository interface {
	Create(ctx context.Context, a *Approval) error
	Get(ctx context.Context, id string) (*Approval, error)
	ListByRun(ctx context.Context, runID string) ([]*Approval, error)
	// Save 以 expectedVersion 做 CAS 写入。
	Save(ctx context.Context, a *Approval, expectedVersion int64) error
}
