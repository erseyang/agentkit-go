package agentkit_test

import (
	"context"
	"errors"
	"sync/atomic"
	"testing"
	"time"

	agentkit "go.qbxhub.com/agentkit-go"
	"go.qbxhub.com/agentkit-go/agenttest"
	"go.qbxhub.com/agentkit-go/core/approval"
	"go.qbxhub.com/agentkit-go/core/conversation"
	"go.qbxhub.com/agentkit-go/core/run"
)

// crashable 模拟失联的执行方：frozen 时无法续租。
type crashable struct {
	run.LeaseRepository
	frozen atomic.Bool
	// beforeSave 在保存之前调用，用于制造竞态。
	beforeSave func(r *run.Run)
}

func (c *crashable) RenewLease(ctx context.Context, l run.Lease, ttl time.Duration) (bool, error) {
	if c.frozen.Load() {
		return false, errStorage
	}
	return c.LeaseRepository.RenewLease(ctx, l, ttl)
}

func (c *crashable) Save(ctx context.Context, r *run.Run, expected int64) error {
	if c.beforeSave != nil {
		c.beforeSave(r)
	}
	return c.LeaseRepository.Save(ctx, r, expected)
}

func sharedStores() agentkit.Stores {
	return agentkit.Stores{Runs: run.NewMemoryRepository(), Approvals: approval.NewMemoryRepository(),
		Sessions: conversation.NewMemorySessionRepository(), Events: run.NewMemoryEventSink()}
}

func lastEvent(t *testing.T, ag *agentkit.Agent, id string) (agentkit.StreamEvent, error) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	evs, err := collectEvents(t, ag.Subscribe(ctx, id, 0))
	if len(evs) == 0 {
		t.Fatalf("no events, err = %v", err)
	}
	return evs[len(evs)-1], err
}

func blocker(started chan<- string) agentkit.Tool {
	return agentkit.NewTool("block", "阻塞", func(ctx context.Context, _ struct{}) (string, error) {
		info, _ := agentkit.CallInfoFrom(ctx)
		started <- info.RunID
		<-ctx.Done()
		return "", ctx.Err()
	})
}

var callBlock = agenttest.ToolReply(agenttest.Call("c1", "block", "{}"))

func TestCancelFromOtherInstance(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	stores, started := sharedStores(), make(chan string, 1)
	lease := agentkit.WithLease(5*time.Second, 20*time.Millisecond)
	a := mustAgent(t, "a", agentkit.WithStores(stores), lease, agentkit.WithTools(blocker(started)),
		agentkit.WithLLM(agenttest.NewMockScriptedLLM(callBlock, callBlock)))
	b := mustAgent(t, "a", agentkit.WithStores(stores), lease, agentkit.WithTools(blocker(started)),
		agentkit.WithLLM(agenttest.NewMockScriptedLLM(callBlock)))
	for _, tt := range []struct{ runner, canceller *agentkit.Agent }{{a, b}, {b, a}} {
		id, err := tt.runner.Start(ctx, agentkit.RunRequest{Input: "x"})
		if err != nil {
			t.Fatal(err)
		}
		<-started
		start := time.Now()
		if err := tt.canceller.Cancel(ctx, id); err != nil {
			t.Fatal(err)
		}
		if ev, _ := lastEvent(t, tt.canceller, id); ev.Type != agentkit.EventRunCancelled {
			t.Errorf("last event = %+v", ev)
		}
		if d := time.Since(start); d > 2*time.Second {
			t.Errorf("cancel took %s", d)
		}
		if err := tt.canceller.Cancel(ctx, id); !errors.Is(err, agentkit.ErrRunFinished) {
			t.Errorf("cancel twice: %v", err)
		}
	}
}

// 取消根运行时子运行一并停止；也可以只取消子运行，主控收到工具错误后继续。
func TestCancelSubAgentFromOtherInstance(t *testing.T) {
	t.Parallel()
	for _, target := range []string{"root", "child"} {
		t.Run(target, func(t *testing.T) {
			t.Parallel()
			ctx := context.Background()
			stores, started := sharedStores(), make(chan string, 1)
			child := mustAgent(t, "child", agentkit.WithTools(blocker(started)), agentkit.WithLLM(agenttest.NewMockScriptedLLM(callBlock)))
			main := mustAgent(t, "main", agentkit.WithStores(stores), agentkit.WithLease(0, 20*time.Millisecond),
				agentkit.WithTools(agentkit.AsSubAgentTool(child, "子")), agentkit.WithLLM(agenttest.NewMockScriptedLLM(
					agenttest.ToolReply(agenttest.Call("m1", "child", task{"x"})), agenttest.TextReply("好"))))
			other := mustAgent(t, "main", agentkit.WithStores(stores), agentkit.WithLLM(agenttest.NewMockScriptedLLM()))
			root, err := main.Start(ctx, agentkit.RunRequest{Input: "x"})
			if err != nil {
				t.Fatal(err)
			}
			childID := <-started
			id, want := root, agentkit.EventRunCancelled
			if target == "child" {
				id, want = childID, agentkit.EventRunCompleted
			}
			if err := other.Cancel(ctx, id); err != nil {
				t.Fatal(err)
			}
			if ev, _ := lastEvent(t, other, root); ev.Type != want {
				t.Errorf("root ended with %s", ev.Type)
			}
			if r, _ := other.GetRun(ctx, childID); r.Status != agentkit.RunCancelled {
				t.Errorf("child = %s", r.Status)
			}
		})
	}
}

func TestLeaseUnsupportedStores(t *testing.T) {
	ctx := context.Background()
	started := make(chan string, 1)
	for name, stores := range map[string]agentkit.Stores{
		"runs":   {Runs: struct{ run.Repository }{run.NewMemoryRepository()}, Events: run.NewMemoryEventSink()},
		"events": {Runs: run.NewMemoryRepository(), Events: struct{ run.EventSink }{run.NewMemoryEventSink()}},
	} {
		t.Run(name, func(t *testing.T) {
			a := mustAgent(t, "a", agentkit.WithStores(stores), agentkit.WithTools(blocker(started)), agentkit.WithLLM(agenttest.NewMockScriptedLLM(callBlock)))
			b := mustAgent(t, "a", agentkit.WithStores(stores), agentkit.WithLLM(agenttest.NewMockScriptedLLM()))
			id, _ := a.Start(ctx, agentkit.RunRequest{Input: "x"})
			<-started
			if err := b.Cancel(ctx, id); !errors.Is(err, agentkit.ErrRunNotLocal) {
				t.Errorf("cancel = %v", err)
			}
			if _, err := b.RecoverInterrupted(ctx); !errors.Is(err, agentkit.ErrLeaseUnsupported) {
				t.Errorf("recover = %v", err)
			}
			if err := a.Cancel(ctx, id); err != nil {
				t.Error(err)
			}
			_ = a.Shutdown(ctx)
		})
	}
	if _, err := agentkit.New("a", agentkit.WithLLM(agenttest.NewMockScriptedLLM()), agentkit.WithLease(time.Second, time.Second)); err == nil {
		t.Error("TTL shorter than two intervals must be rejected")
	}
}

// 执行方在恢复审批后失联：运行被标为中断，订阅方收到结束事件，会话可用；
// 旧执行方醒来后不再执行工具，也不能写入状态、事件与会话。
func TestRecoverInterrupted(t *testing.T) {
	t.Parallel()
	for name, window := range map[string]time.Duration{"direct": 0, "merging": 5 * time.Millisecond} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			ctx := context.Background()
			stores := sharedStores()
			runs := &crashable{LeaseRepository: stores.Runs.(run.LeaseRepository)}
			crashed := stores
			crashed.Runs = runs
			started, release := make(chan struct{}), make(chan struct{})
			var after atomic.Int32
			stuck := agentkit.NewTool("stuck", "不响应取消", func(context.Context, struct{}) (string, error) {
				close(started)
				<-release
				return "ok", nil
			})
			late := agentkit.NewTool("late", "不应执行", func(context.Context, struct{}) (string, error) { after.Add(1); return "", nil })
			var rf refunds
			lease := agentkit.WithLease(200*time.Millisecond, 20*time.Millisecond)
			a := mustAgent(t, "a", agentkit.WithStores(crashed), lease, agentkit.WithDeltaMerging(window),
				agentkit.WithTools(rf.tool(agentkit.BlockOnApproval()), stuck, late), agentkit.WithPolicy(approveTool("refund", agentkit.ApprovalSync)),
				agentkit.WithLLM(agenttest.NewMockScriptedLLM(
					with(agenttest.ToolReply(agenttest.Call("c1", "refund", refundArgs{"SO", 1})), tokens(100, 10)),
					with(agenttest.ToolReply(agenttest.Call("c2", "stuck", "{}")), tokens(200, 20)),
					agenttest.ToolReply(agenttest.Call("c3", "late", "{}")), agenttest.TextReply("旧"))))
			b := mustAgent(t, "b", agentkit.WithStores(stores), lease, agentkit.WithLLM(agenttest.NewMockScriptedLLM(agenttest.TextReply("新"))))

			res, err := a.Run(ctx, agentkit.RunRequest{SessionID: "s", Input: "x"})
			if err != nil || res.Status != agentkit.RunWaiting {
				t.Fatalf("%+v, %v", res, err)
			}
			if _, err := a.Decide(ctx, res.ApprovalIDs[0], agentkit.Decision{Approve: true}); err != nil {
				t.Fatal(err)
			}
			resumed := make(chan error, 1)
			go func() { _, err := a.ResumeRun(ctx, res.RunID); resumed <- err }()
			<-started
			if ids, err := b.RecoverInterrupted(ctx); err != nil || len(ids) != 0 {
				t.Fatalf("a live run was recovered: %v, %v", ids, err)
			}
			runs.frozen.Store(true)

			// 挂起等待的订阅方在中断后收到结束事件。
			waitEv, _ := stores.Events.Read(ctx, res.RunID, 0, 0)
			var after0 uint64
			for _, ev := range waitEv {
				if ev.Type == agentkit.EventRunWaiting {
					after0 = ev.Seq
				}
			}
			type end struct {
				ev  agentkit.StreamEvent
				err error
			}
			ended := make(chan end, 1)
			go func() {
				var e end
				for e.ev, e.err = range b.Subscribe(ctx, res.RunID, after0) {
				}
				ended <- e
			}()
			var ids []string
			for deadline := time.Now().Add(10 * time.Second); len(ids) == 0 && time.Now().Before(deadline); time.Sleep(10 * time.Millisecond) {
				if ids, err = b.RecoverInterrupted(ctx); err != nil {
					t.Fatal(err)
				}
			}
			if len(ids) != 1 || ids[0] != res.RunID {
				t.Fatalf("recovered = %v", ids)
			}
			e := <-ended
			want := sum(tokens(100, 10), tokens(200, 20))
			if e.ev.Type != agentkit.EventRunFailed || e.ev.Code != run.CodeInterrupted || !errors.Is(e.err, agentkit.ErrRunInterrupted) ||
				e.ev.Usage == nil || *e.ev.Usage != want || *e.ev.TotalUsage != want {
				t.Errorf("end = %+v, %v", e.ev, e.err)
			}
			if _, err := b.Run(ctx, agentkit.RunRequest{SessionID: "s", Input: "y"}); err != nil {
				t.Errorf("session must accept new runs: %v", err)
			}

			before, _ := stores.Events.Read(ctx, res.RunID, 0, 0)
			runs.frozen.Store(false) // 旧执行方恢复
			close(release)
			if err := <-resumed; !errors.Is(err, agentkit.ErrRunInterrupted) {
				t.Errorf("old executor returned %v", err)
			}
			_ = a.Shutdown(ctx)
			time.Sleep(2 * window)
			if evs, _ := stores.Events.Read(ctx, res.RunID, 0, 0); len(evs) != len(before) {
				t.Errorf("old executor wrote %v", types(evs[len(before):]))
			}
			r, _ := b.GetRun(ctx, res.RunID)
			s, _ := stores.Sessions.Get(ctx, "s")
			if r.Status != agentkit.RunFailed || after.Load() != 0 || len(s.Turns) != 1 || s.Turns[0].Messages[1].Text() != "新" {
				t.Errorf("status = %s, late tool = %d, session = %+v", r.Status, after.Load(), s)
			}
			if ids, err := b.RecoverInterrupted(ctx); err != nil || len(ids) != 0 {
				t.Errorf("recovered twice: %v, %v", ids, err)
			}
		})
	}
}

// 长时间卡顿的执行方醒来时还不知道租约已丢失：第一次写入被拒绝后立即停止，不再执行工具。
func TestStaleExecutorStopsBeforeTools(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	stores := sharedStores()
	repo := stores.Runs.(run.LeaseRepository)
	var calls atomic.Int32
	danger := agentkit.NewTool("danger", "", func(context.Context, struct{}) (string, error) { calls.Add(1); return "", nil })
	inModel, wake := make(chan struct{}), make(chan struct{})
	llm := &partialLLM{MockScriptedLLM: agenttest.NewMockScriptedLLM(agenttest.ToolReply(agenttest.Call("c", "danger", "{}"))), scripted: 1}
	a := mustAgent(t, "a", agentkit.WithStores(stores), agentkit.WithTools(danger), agentkit.WithLLM(llm),
		agentkit.WithLease(time.Hour, 10*time.Minute), // 续租协程在测试期间不会触发
		agentkit.WithRuntimeContext(func(context.Context, agentkit.Principal) string { close(inModel); <-wake; return "" }))
	id, err := a.Start(ctx, agentkit.RunRequest{Input: "x"})
	if err != nil {
		t.Fatal(err)
	}
	<-inModel
	if _, err := repo.RenewLease(ctx, run.Lease{RunID: id, Token: 1}, -time.Second); err != nil { // 直接令其过期
		t.Fatal(err)
	}
	b := mustAgent(t, "a", agentkit.WithStores(stores), agentkit.WithLLM(agenttest.NewMockScriptedLLM()))
	if ids, err := b.RecoverInterrupted(ctx); err != nil || len(ids) != 1 {
		t.Fatalf("recovered = %v, %v", ids, err)
	}
	close(wake)
	_ = a.Shutdown(ctx)
	evs, _ := stores.Events.Read(ctx, id, 0, 0)
	if calls.Load() != 0 || evs[len(evs)-1].Type != agentkit.EventRunFailed {
		t.Errorf("tool calls = %d, events = %v", calls.Load(), types(evs))
	}
}

// 长于 TTL 的运行靠续租保持存活；存储中断超过 TTL 时执行方自行停止，恢复后如实记录为中断。
func TestLeaseOutage(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	stores := sharedStores()
	runs := &crashable{LeaseRepository: stores.Runs.(run.LeaseRepository)}
	stores.Runs = runs
	started := make(chan string, 1)
	a := mustAgent(t, "a", agentkit.WithStores(stores), agentkit.WithTools(agentkit.NewTool("block", "", func(ctx context.Context, _ struct{}) (string, error) {
		started <- ""
		<-ctx.Done()
		runs.frozen.Store(false)
		return "", ctx.Err()
	})), agentkit.WithLLM(agenttest.NewMockScriptedLLM(callBlock)), agentkit.WithLease(100*time.Millisecond, 20*time.Millisecond))
	id, err := a.Start(ctx, agentkit.RunRequest{Input: "x"})
	if err != nil {
		t.Fatal(err)
	}
	<-started
	time.Sleep(300 * time.Millisecond)
	if r, _ := a.GetRun(ctx, id); r.Status != agentkit.RunRunning {
		t.Fatalf("status = %s", r.Status)
	}
	runs.frozen.Store(true)
	if ev, err := lastEvent(t, a, id); ev.Code != run.CodeInterrupted || !errors.Is(err, agentkit.ErrRunInterrupted) {
		t.Errorf("last event = %+v, %v", ev, err)
	}
}

// 取消请求恰好在挂起之前到达：不能丢失，否则运行会继续等待审批。
func TestCancelWhileSuspending(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	stores := sharedStores()
	runs := &crashable{LeaseRepository: stores.Runs.(run.LeaseRepository)}
	runs.beforeSave = func(r *run.Run) {
		if r.Status == run.StatusWaiting {
			if err := runs.RequestCancel(ctx, r.ID); err != nil {
				t.Error(err)
			}
		}
	}
	stores.Runs = runs
	var rf refunds
	ag := approvalAgent(t, "a", &rf, agenttest.ToolReply(agenttest.Call("c1", "refund", refundArgs{"SO", 1})), agenttest.TextReply("好"))(agentkit.WithStores(stores))
	res, err := ag.Run(ctx, agentkit.RunRequest{SessionID: "s", Input: "x"})
	if !errors.Is(err, context.Canceled) || res.Status != agentkit.RunCancelled {
		t.Fatalf("%+v, %v", res, err)
	}
	if _, err := ag.Run(ctx, agentkit.RunRequest{SessionID: "s", Input: "y"}); err != nil {
		t.Errorf("session must accept new runs: %v", err)
	}
}

// 子 Agent 与主控一起中断：各自被标为中断，主控的 TotalUsage 含子运行。
func TestRecoverInterruptedTree(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	stores := sharedStores()
	runs := &crashable{LeaseRepository: stores.Runs.(run.LeaseRepository)}
	crashed := stores
	crashed.Runs = runs
	started, release := make(chan string, 1), make(chan struct{})
	stuck := agentkit.NewTool("block", "", func(ctx context.Context, _ struct{}) (string, error) {
		info, _ := agentkit.CallInfoFrom(ctx)
		started <- info.RunID
		<-release
		return "", nil
	})
	child := mustAgent(t, "child", agentkit.WithTools(stuck), agentkit.WithLLM(agenttest.NewMockScriptedLLM(with(callBlock, tokens(10, 1)))))
	main := mustAgent(t, "main", agentkit.WithStores(crashed), agentkit.WithLease(100*time.Millisecond, 20*time.Millisecond),
		agentkit.WithTools(agentkit.AsSubAgentTool(child, "子")), agentkit.WithLLM(agenttest.NewMockScriptedLLM(
			with(agenttest.ToolReply(agenttest.Call("m1", "child", task{"x"})), tokens(100, 10)))))
	other := mustAgent(t, "other", agentkit.WithStores(stores), agentkit.WithLLM(agenttest.NewMockScriptedLLM()))
	root, err := main.Start(ctx, agentkit.RunRequest{Input: "x"})
	if err != nil {
		t.Fatal(err)
	}
	childID := <-started
	runs.frozen.Store(true)
	time.Sleep(200 * time.Millisecond)
	if ids, err := other.RecoverInterrupted(ctx); err != nil || len(ids) != 2 {
		t.Fatalf("recovered = %v, %v", ids, err)
	}
	ev, _ := lastEvent(t, other, root)
	if ev.Agent != "main" || *ev.Usage != tokens(100, 10) || *ev.TotalUsage != sum(tokens(100, 10), tokens(10, 1)) {
		t.Errorf("root = %+v", ev)
	}
	if ev, _ := lastEvent(t, other, childID); ev.Code != run.CodeInterrupted || ev.Agent != "child" {
		t.Errorf("child = %+v", ev)
	}
	runs.frozen.Store(false)
	close(release)
	_ = main.Shutdown(ctx)
	if evs, _ := stores.Events.Read(ctx, root, 0, 0); evs[len(evs)-1].Type != agentkit.EventRunFailed {
		t.Errorf("events = %v", types(evs))
	}
}

// 失去租约的执行方即使拿到了完整回复，也不能把它追加进会话。
func TestStaleExecutorCannotCompleteSession(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	stores := sharedStores()
	inModel, wake := make(chan struct{}), make(chan struct{})
	a := mustAgent(t, "a", agentkit.WithStores(stores), agentkit.WithLease(time.Hour, 10*time.Minute),
		agentkit.WithDeltaMerging(time.Hour), // 增量不立即写入，直到模型返回后才发现租约已丢失
		agentkit.WithLLM(agenttest.NewMockScriptedLLM(agenttest.TextReply("旧"))),
		agentkit.WithRuntimeContext(func(context.Context, agentkit.Principal) string { close(inModel); <-wake; return "" }))
	id, err := a.Start(ctx, agentkit.RunRequest{SessionID: "s", Input: "x"})
	if err != nil {
		t.Fatal(err)
	}
	<-inModel
	if _, err := stores.Runs.(run.LeaseRepository).RenewLease(ctx, run.Lease{RunID: id, Token: 1}, -time.Second); err != nil {
		t.Fatal(err)
	}
	b := mustAgent(t, "a", agentkit.WithStores(stores), agentkit.WithLLM(agenttest.NewMockScriptedLLM()))
	if ids, err := b.RecoverInterrupted(ctx); err != nil || len(ids) != 1 {
		t.Fatalf("recovered = %v, %v", ids, err)
	}
	close(wake)
	_ = a.Shutdown(ctx)
	s, _ := stores.Sessions.Get(ctx, "s")
	r, _ := b.GetRun(ctx, id)
	evs, _ := stores.Events.Read(ctx, id, 0, 0)
	if len(s.Turns) != 0 || r.Status != agentkit.RunFailed || evs[len(evs)-1].Type != agentkit.EventRunFailed {
		t.Errorf("turns = %d, status = %s, events = %v", len(s.Turns), r.Status, types(evs))
	}
}
