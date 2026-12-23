package engine

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"time"

	"go.qbxhub.com/agentkit-go/app/runner"
	"go.qbxhub.com/agentkit-go/core/conversation"
	"go.qbxhub.com/agentkit-go/core/run"
)

const (
	defaultLeaseTTL      = 30 * time.Second
	defaultLeaseInterval = 3 * time.Second
	recoverBatch         = 100
)

// LeaseConfig 控制执行期间的租约。仅在存储支持时生效（见 run.LeaseRepository）。
type LeaseConfig struct {
	// TTL 是租约有效期，默认 30 秒：执行方失联超过它，运行才会被视为中断。
	TTL time.Duration
	// Interval 是续租间隔，默认 3 秒（TTL 较短时为 TTL 的 1/3）。其他实例的取消请求
	// 在续租时发现，因此它也是跨实例取消的延迟上限（不含存储耗时）。
	Interval time.Duration
}

func (c LeaseConfig) withDefaults() (LeaseConfig, error) {
	if c.TTL <= 0 {
		c.TTL = max(defaultLeaseTTL, 3*c.Interval)
	}
	if c.Interval <= 0 {
		c.Interval = min(defaultLeaseInterval, c.TTL/3)
	}
	if c.TTL < 2*c.Interval {
		return c, fmt.Errorf("engine: lease TTL %s must be at least twice the renew interval %s", c.TTL, c.Interval)
	}
	return c, nil
}

// leaser 返回支持租约的仓储；存储不支持时返回 nil。没有事件流的配合就无法拒绝旧执行方
// 写入，因此两者都支持才启用。
func leaser(s Stores) run.LeaseRepository {
	if _, ok := s.Events.(run.FencedEventSink); !ok {
		return nil
	}
	l, _ := s.Runs.(run.LeaseRepository)
	return l
}

// keeper 维持一次执行的租约。为 nil 表示存储不支持租约。
type keeper struct {
	repo  run.LeaseRepository
	lease run.Lease
	cfg   LeaseConfig

	mu     sync.Mutex
	until  time.Time // 本地估计的到期时间，早于存储中的实际值
	lost   bool
	cancel context.CancelCauseFunc // hold 之后有效
}

func (k *keeper) token() int64 {
	if k == nil {
		return 0
	}
	return k.lease.Token
}

// lose 记录租约已被接管，并停止执行。
func (k *keeper) lose() {
	if k == nil {
		return
	}
	k.mu.Lock()
	defer k.mu.Unlock()
	k.lost = true
	if k.cancel != nil {
		k.cancel(run.ErrInterrupted)
	}
}

func (k *keeper) state() (until time.Time, lost bool) {
	k.mu.Lock()
	defer k.mu.Unlock()
	return k.until, k.lost
}

func (k *keeper) renew(ctx context.Context) (cancelRequested bool, err error) {
	start := time.Now()
	cancelRequested, err = k.repo.RenewLease(ctx, k.lease, k.cfg.TTL)
	switch {
	case err == nil:
		k.mu.Lock()
		k.until = start.Add(k.cfg.TTL)
		k.mu.Unlock()
	case errors.Is(err, run.ErrLeaseLost):
		k.lose()
	}
	return cancelRequested, err
}

// hold 开始定时续租，返回执行应使用的 ctx：收到取消请求、租约被接管或到期仍无法续租时，
// 它被取消（后两种情况的 Cause 为 run.ErrInterrupted）。结束后必须调用 stop。
func (k *keeper) hold(ctx context.Context) (_ context.Context, stop func()) {
	if k == nil {
		return ctx, func() {}
	}
	base := context.WithoutCancel(ctx)
	ctx, cancel := context.WithCancelCause(ctx)
	k.mu.Lock()
	k.cancel = cancel
	k.mu.Unlock()
	rctx, stopRenew := context.WithCancel(base)
	done := make(chan struct{})
	go func() {
		defer close(done)
		t := time.NewTicker(k.cfg.Interval)
		defer t.Stop()
		for {
			select {
			case <-rctx.Done():
				return
			case <-t.C:
			}
			until, _ := k.state()
			tctx, done := context.WithDeadline(rctx, until)
			requested, err := k.renew(tctx)
			done()
			switch {
			case rctx.Err() != nil || errors.Is(err, run.ErrLeaseLost):
				return
			case err != nil && !time.Now().Before(until):
				cancel(run.ErrInterrupted) // 可能已被接管：先停止，由 finish 确认
				return
			case requested:
				cancel(context.Canceled) // 继续续租，直到收尾完成
			}
		}
	}()
	return ctx, func() {
		stopRenew()
		<-done
		cancel(nil)
	}
}

// confirm 在写入结局前确认仍持有租约，并为写入过程续足一个 TTL。
// held 为 false 且 lost 为 false 表示存储暂时不可用，无法确认。
func (k *keeper) confirm(ctx context.Context) (held, lost bool) {
	if k == nil {
		return true, false
	}
	for i := 0; ; i++ {
		_, err := k.renew(ctx)
		if err == nil {
			return true, false
		}
		if errors.Is(err, run.ErrLeaseLost) {
			return false, true
		}
		if i == len(saveRetryDelays) {
			until, _ := k.state()
			return time.Now().Before(until), false
		}
		time.Sleep(saveRetryDelays[i])
	}
}

// taken 报告保存运行失败是否因为租约已被接管。
func (k *keeper) taken(err error) bool { return k != nil && errors.Is(err, run.ErrVersionConflict) }

// createRun 保存新运行；存储支持时同时取得租约。
func createRun(ctx context.Context, stores Stores, r *run.Run, cfg LeaseConfig) (*keeper, error) {
	l := leaser(stores)
	if l == nil {
		return nil, stores.Runs.Create(ctx, r)
	}
	until := time.Now().Add(cfg.TTL)
	lease, err := l.CreateWithLease(ctx, r, cfg.TTL)
	if err != nil {
		return nil, err
	}
	return &keeper{repo: l, lease: lease, cfg: cfg, until: until}, nil
}

// claimRun 抢占挂起的运行；存储支持时同时取得新租约。
func claimRun(ctx context.Context, stores Stores, r *run.Run, cfg LeaseConfig) (*run.Run, *keeper, error) {
	l := leaser(stores)
	if l == nil {
		claimed, err := stores.Runs.ClaimForResume(ctx, r.ID, r.Version)
		return claimed, nil, err
	}
	until := time.Now().Add(cfg.TTL)
	claimed, lease, err := l.ClaimForResumeWithLease(ctx, r.ID, r.Version, cfg.TTL)
	if err != nil {
		return nil, nil, err
	}
	return claimed, &keeper{repo: l, lease: lease, cfg: cfg, until: until}, nil
}

// lostOutcome 是失去租约后的结局：由接管者写入存储，执行方不再写任何东西。
func (x *execution) lostOutcome(out runner.Outcome) runner.Outcome {
	x.lease.lose()
	x.err = run.ErrInterrupted
	out.Status, out.Err = run.StatusFailed, run.ErrInterrupted
	return out
}

// ErrLeaseUnsupported 表示存储不支持租约，无法发现中断的运行。
var ErrLeaseUnsupported = errors.New("engine: stores do not support leases")

// RecoverInterrupted 找出执行方已失联（租约过期）的运行并标为 failed：写入错误代码为
// interrupted 的 run_failed 事件，清除会话的等待标记。返回处理的运行 ID。
//
// 处理默认存储中的全部运行，不限于本 Agent 的；可在多个实例上同时调用，每个运行只会被
// 处理一次。不会重跑。个别运行处理失败时继续处理其余的，错误合并返回，下次调用会重试。
func (e *Engine) RecoverInterrupted(ctx context.Context) ([]string, error) {
	repo := leaser(e.cfg.Stores)
	if repo == nil {
		return nil, ErrLeaseUnsupported
	}
	var recovered []string
	for {
		ids, err := repo.ExpiredLeases(ctx, recoverBatch)
		if err != nil {
			return recovered, err
		}
		var errs []error
		progress := false
		for _, id := range ids {
			if err := ctx.Err(); err != nil {
				return recovered, errors.Join(append(errs, err)...)
			}
			switch err := e.recoverRun(ctx, repo, id); {
			case err == nil:
				recovered, progress = append(recovered, id), true
			case errors.Is(err, run.ErrLeaseLost): // 已续租或被其他实例处理
			default:
				errs = append(errs, fmt.Errorf("recover run %s: %w", id, err))
			}
		}
		if len(errs) > 0 || !progress || len(ids) < recoverBatch {
			return recovered, errors.Join(errs...)
		}
	}
}

func (e *Engine) recoverRun(ctx context.Context, repo run.LeaseRepository, id string) error {
	r, lease, err := repo.TakeOverLease(ctx, id, e.cfg.Lease.TTL)
	if err != nil {
		return err
	}
	// 接管之后必须写完，不随调用方取消。中途失败时租约会再次过期，由下次调用重试。
	ctx = context.WithoutCancel(ctx)
	stores := e.cfg.Stores
	own, total := eventUsage(ctx, repo, stores.Events, r)
	if err := updateRun(ctx, repo, r, func(r *run.Run) error {
		r.Error = run.ErrInterrupted.Error()
		return r.TransitionTo(run.StatusFailed, time.Now())
	}); err != nil {
		return err
	}
	clearSessionWaiting(ctx, stores.Sessions, r.SessionID, r.ID)
	principal, _ := e.cfg.Codec.Decode(r.Principal)
	proj := e.projector(stores, r.ID, principal)
	proj.Agent, proj.Token = r.AgentName, lease.Token
	_, err = emitFinal(ctx, proj, run.Event{Type: run.EventRunFailed, Usage: &own, TotalUsage: &total,
		Error: run.ErrInterrupted.Error(), Code: run.CodeInterrupted})
	return err
}

// eventUsage 从事件流汇总中断的运行已上报的用量：执行方没来得及写入累计值。
// 尽力而为，读取失败的部分不计入。
func eventUsage(ctx context.Context, repo run.LeaseRepository, sink run.EventSink, r *run.Run) (own, total conversation.Usage) {
	sum := func(id string) (u conversation.Usage) {
		var last uint64
		for {
			evs, err := sink.Read(ctx, id, last, 1024)
			if err != nil || len(evs) == 0 {
				return u
			}
			for _, ev := range evs {
				last = ev.Seq
				if ev.Type == run.EventModelCall && ev.ModelCall != nil {
					u = u.Add(ev.ModelCall.Usage)
				}
			}
		}
	}
	own = sum(r.ID)
	total = own
	tree, err := repo.ListByRoot(ctx, r.RootID)
	if err != nil {
		return own, total
	}
	seen := map[string]bool{r.ID: true}
	for grown := true; grown; { // 逐层找出 r 的后代
		grown = false
		for _, c := range tree {
			if !seen[c.ID] && seen[c.ParentID] {
				seen[c.ID], grown = true, true
				total = total.Add(sum(c.ID))
			}
		}
	}
	return own, total
}
