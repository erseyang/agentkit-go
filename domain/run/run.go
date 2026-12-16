// Package run 定义执行上下文：Run 聚合、状态机、共享预算与领域事件。
package run

import (
	"context"
	"errors"
	"fmt"
	"time"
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
)

// Principal 是发起人身份快照。恢复执行时按它还原权限，而非审批人身份。
type Principal struct {
	Subject string            `json:"subject"`
	Tenant  string            `json:"tenant,omitempty"`
	Roles   []string          `json:"roles,omitempty"`
	Attrs   map[string]string `json:"attrs,omitempty"`
}

// Run 是单次后台运行的聚合根。Version 用于跨 Pod CAS 抢占。
type Run struct {
	ID        string    `json:"id"`
	SessionID string    `json:"session_id,omitempty"`
	AgentName string    `json:"agent_name"`
	Status    Status    `json:"status"`
	Version   int64     `json:"version"`
	Principal Principal `json:"principal"`
	Error     string    `json:"error,omitempty"`
	CreatedAt time.Time `json:"created_at"`
	UpdatedAt time.Time `json:"updated_at"`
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

// RunRepository 是 Run 聚合的仓储端口。
type RunRepository interface {
	Create(ctx context.Context, r *Run) error
	Get(ctx context.Context, id string) (*Run, error)
	// Save 以 expectedVersion 做 CAS 写入，不符时返回 ErrVersionConflict。
	Save(ctx context.Context, r *Run, expectedVersion int64) error
	// ClaimForResume 原子地把 waiting 状态的 Run 抢占为 running，只有一个 Pod 能成功。
	ClaimForResume(ctx context.Context, id string, expectedVersion int64) (*Run, error)
}
