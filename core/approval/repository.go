package approval

import "context"

// Repository 是 Approval 聚合的仓储端口。
type Repository interface {
	Create(ctx context.Context, a *Approval) error
	Get(ctx context.Context, id string) (*Approval, error)
	// ListByRun 返回 RunID 或 RootRunID 等于 runID 的审批单，按创建时间排序。
	ListByRun(ctx context.Context, runID string) ([]*Approval, error)
	// Save 以 expectedVersion 做 CAS 写入。
	Save(ctx context.Context, a *Approval, expectedVersion int64) error
}
