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
	ErrAlreadyExists   = errors.New("approval: already exists")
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
	ID         string          `json:"id"`
	RunID      string          `json:"run_id"`      // 发起工具调用的运行（可能是子 Agent 运行）
	RootRunID  string          `json:"root_run_id"` // 调用树根运行，前端按它订阅事件
	Agent      string          `json:"agent"`       // 拥有该工具的 Agent 名
	ToolCallID string          `json:"tool_call_id"`
	ToolName   string          `json:"tool_name"`
	Mode       Mode            `json:"mode"`
	Status     Status          `json:"status"`
	Version    int64           `json:"version"`
	Args       json.RawMessage `json:"args"`
	// Schema 是工具参数 Schema 快照，用于决策时立即校验 ModifiedArgs。
	Schema       json.RawMessage `json:"schema,omitempty"`
	ModifiedArgs json.RawMessage `json:"modified_args,omitempty"`
	Preview      *Preview        `json:"preview,omitempty"`
	// TriggerChain 是触发链路：Agent 路径以及此前返回过不可信数据的工具。
	TriggerChain []string  `json:"trigger_chain,omitempty"`
	Reason       string    `json:"reason,omitempty"` // 风控给出的需审批原因
	Approver     string    `json:"approver,omitempty"`
	Comment      string    `json:"comment,omitempty"` // 审批人意见
	CreatedAt    time.Time `json:"created_at"`
	ExpiresAt    time.Time `json:"expires_at"`
	DecidedAt    time.Time `json:"decided_at,omitempty"`

	// 执行结果：工具在批准后执行，结果保存在审批单上，重复恢复时不再重跑。
	Executed      bool      `json:"executed,omitempty"`
	Result        string    `json:"result,omitempty"`
	ResultIsError bool      `json:"result_is_error,omitempty"`
	ExecutedAt    time.Time `json:"executed_at,omitempty"`
}

// Decision 是审批人的决策。
type Decision struct {
	Approve  bool
	Approver string
	// Comment 是审批意见，会随结果回注给模型。
	Comment string
	// ModifiedArgs 是人工修正后的参数，只在批准时生效；执行前会重过 Schema 与风控复核。
	ModifiedArgs json.RawMessage
}

// Decide 应用一次决策。重复决策返回 ErrAlreadyDecided，过期返回 ErrExpired（并置为 expired）。
func (a *Approval) Decide(d Decision, now time.Time) error {
	if a.Status != StatusPending {
		return ErrAlreadyDecided
	}
	if a.Expire(now) {
		return ErrExpired
	}
	if d.Approve {
		a.Status = StatusApproved
		a.ModifiedArgs = d.ModifiedArgs
	} else {
		a.Status = StatusRejected
	}
	a.Approver = d.Approver
	a.Comment = d.Comment
	a.DecidedAt = now
	a.Version++
	return nil
}

// Expire 在待审批单超过 TTL 时把它置为 expired，返回是否发生了变化。
func (a *Approval) Expire(now time.Time) bool {
	if a.Status != StatusPending || a.ExpiresAt.IsZero() || !now.After(a.ExpiresAt) {
		return false
	}
	a.Status = StatusExpired
	a.Version++
	return true
}

// Decided 报告审批单是否已有结论（批准 / 拒绝 / 过期）。
func (a *Approval) Decided() bool { return a.Status != StatusPending }

// Modified 报告审批人是否修改了参数。
func (a *Approval) Modified() bool {
	return a.Status == StatusApproved && len(a.ModifiedArgs) > 0
}

// RecordResult 记录批准后的执行结果。只能记录一次。
func (a *Approval) RecordResult(content string, isError bool, now time.Time) error {
	if a.Status != StatusApproved {
		return errors.New("approval: result recorded for non-approved approval")
	}
	if a.Executed {
		return errors.New("approval: result already recorded")
	}
	a.Executed = true
	a.Result = content
	a.ResultIsError = isError
	a.ExecutedAt = now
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
	// ListByRun 返回 RunID 或 RootRunID 等于 runID 的审批单，按创建时间排序。
	ListByRun(ctx context.Context, runID string) ([]*Approval, error)
	// Save 以 expectedVersion 做 CAS 写入。
	Save(ctx context.Context, a *Approval, expectedVersion int64) error
}
