package run

import (
	"context"
	"errors"
	"time"
)

var (
	// ErrLeaseLost 表示租约令牌已过时：运行已被其他实例接管，持有者必须停止且不能再写入。
	ErrLeaseLost = errors.New("run: lease lost")
	// ErrInterrupted 表示执行方失联（进程崩溃、长时间卡顿或无法访问存储），运行被中断。
	// 工具可能已经执行过，因此不会自动重跑。
	ErrInterrupted = errors.New("run: interrupted")
)

// Lease 是一次执行持有的租约。Token 在同一运行内严格递增：每次创建、恢复或接管都会得到
// 更大的令牌，旧持有者凭旧令牌的写入会被拒绝。
type Lease struct {
	RunID string
	Token int64 // 从 1 开始
}

// LeaseRepository 是 Repository 的可选扩展，用于跨实例取消与发现中断的运行。
// 只有 Runs 实现本接口且 Events 实现 FencedEventSink 时，框架才启用租约。
//
// 租约只在 running / partially_waiting 状态下有意义，运行挂起或结束后不必释放。租约信息
// 不属于 Run 聚合：续租与取消请求不得改变 Version，Save 不得改变租约。
type LeaseRepository interface {
	Repository
	// CreateWithLease 同 Create，并在同一原子操作中取得租约。
	CreateWithLease(ctx context.Context, r *Run, ttl time.Duration) (Lease, error)
	// ClaimForResumeWithLease 同 ClaimForResume，并在同一原子操作中取得新租约、
	// 清除此前的取消请求。
	ClaimForResumeWithLease(ctx context.Context, id string, expectedVersion int64, ttl time.Duration) (*Run, Lease, error)
	// RenewLease 把租约延长到当前时间之后 ttl，并返回是否有人请求取消。
	// 令牌已过时返回 ErrLeaseLost；已过期但尚未被接管的租约可以续租。
	RenewLease(ctx context.Context, l Lease, ttl time.Duration) (cancelRequested bool, err error)
	// RequestCancel 请求正在执行该运行的实例停止。运行不在执行中时返回 ErrVersionConflict，
	// 没有租约（由不支持租约的版本创建）时返回 ErrLeaseLost，不存在时返回 ErrNotFound。
	RequestCancel(ctx context.Context, id string) error
	// ExpiredLeases 返回仍在执行中、但租约已过期的运行 ID，最早过期的在前；
	// limit <= 0 表示不限。没有租约的运行不返回。
	ExpiredLeases(ctx context.Context, limit int) ([]string, error)
	// TakeOverLease 接管一个 ExpiredLeases 会返回的运行：原子地推进 Version 与令牌，
	// 使旧持有者的写入全部失败。不满足条件（已续租、已结束或被他人接管）时返回 ErrLeaseLost。
	TakeOverLease(ctx context.Context, id string, ttl time.Duration) (*Run, Lease, error)
	// ListByRoot 返回同一调用树的全部运行（含根运行），用于汇总用量。
	ListByRoot(ctx context.Context, rootID string) ([]*Run, error)
}

// FencedEventSink 是 EventSink 的可选扩展：拒绝已失去租约的执行方写入。
type FencedEventSink interface {
	EventSink
	// AppendFenced 同 Append，但记住该运行见过的最大令牌；token 小于它时不写入，
	// 返回 ErrLeaseLost。Append 不带令牌，始终允许（用于审批决策等执行方之外的写入）。
	AppendFenced(ctx context.Context, ev Event, token int64) (Event, error)
}

// Executing 报告运行是否应当有实例正在执行它。
func (s Status) Executing() bool { return s == StatusRunning || s == StatusPartiallyWaiting }
