package sqlstore

import (
	"context"
	"errors"
	"fmt"
	"sync/atomic"
	"testing"
	"time"

	agentkit "go.qbxhub.com/agentkit-go"
	"go.qbxhub.com/agentkit-go/agenttest"
	"go.qbxhub.com/agentkit-go/core/run"
)

// partitioned 模拟与存储失去联系的进程：frozen 时无法续租。
type partitioned struct {
	run.LeaseRepository
	frozen atomic.Bool
}

func (p *partitioned) RenewLease(ctx context.Context, l run.Lease, ttl time.Duration) (bool, error) {
	if p.frozen.Load() {
		return false, errors.New("unreachable")
	}
	return p.LeaseRepository.RenewLease(ctx, l, ttl)
}

// 两个连接池模拟两个进程：跨进程取消，以及进程失联后标为中断并拒绝旧进程写入。
func testLease(t *testing.T, open opener) {
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	first, _ := open(t)
	second, _ := open(t)
	runs := &partitioned{LeaseRepository: first.Stores.Runs.(run.LeaseRepository)}
	stores := first.Stores
	stores.Runs = runs
	started, release := make(chan struct{}, 1), make(chan struct{})
	block := agentkit.NewTool("block", "等待取消", func(ctx context.Context, _ struct{}) (string, error) {
		started <- struct{}{}
		<-ctx.Done()
		return "", ctx.Err()
	})
	stuck := agentkit.NewTool("stuck", "不响应取消", func(context.Context, struct{}) (string, error) {
		started <- struct{}{}
		<-release
		return "ok", nil
	})
	call := func(name string) agenttest.Reply { return agenttest.ToolReply(agenttest.Call("c", name, "{}")) }
	lease := agentkit.WithLease(500*time.Millisecond, 50*time.Millisecond)
	a, err := agentkit.New("a", agentkit.WithStores(stores), lease, agentkit.WithTools(block, stuck),
		agentkit.WithLLM(agenttest.NewMockScriptedLLM(call("block"), call("stuck"), agenttest.TextReply("旧"))))
	if err != nil {
		t.Fatal(err)
	}
	b, err := agentkit.New("a", agentkit.WithStores(second.Stores), lease,
		agentkit.WithLLM(agenttest.NewMockScriptedLLM(agenttest.TextReply("新"))))
	if err != nil {
		t.Fatal(err)
	}
	end := func(id string) (last agentkit.StreamEvent, err error) {
		for last, err = range b.Subscribe(ctx, id, 0) {
		}
		return last, err
	}

	id, err := a.Start(ctx, agentkit.RunRequest{Input: "x"})
	if err != nil {
		t.Fatal(err)
	}
	<-started
	if err := b.Cancel(ctx, id); err != nil {
		t.Fatal(err)
	}
	if ev, err := end(id); ev.Type != agentkit.EventRunCancelled {
		t.Errorf("cancelled run ended with %+v, %v", ev, err)
	}

	session := fmt.Sprint("lease-", time.Now().UnixNano())
	if id, err = a.Start(ctx, agentkit.RunRequest{SessionID: session, Input: "x"}); err != nil {
		t.Fatal(err)
	}
	<-started
	runs.frozen.Store(true)
	recovered := false
	for !recovered && ctx.Err() == nil {
		time.Sleep(50 * time.Millisecond)
		ids, err := b.RecoverInterrupted(ctx)
		if err != nil {
			t.Fatal(err)
		}
		for _, got := range ids { // 契约测试可能留下其他过期的运行
			recovered = recovered || got == id
		}
	}
	if ev, err := end(id); ev.Code != run.CodeInterrupted || !errors.Is(err, agentkit.ErrRunInterrupted) {
		t.Errorf("interrupted run ended with %+v, %v", ev, err)
	}
	if _, err := b.Run(ctx, agentkit.RunRequest{SessionID: session, Input: "y"}); err != nil {
		t.Errorf("session must accept new runs: %v", err)
	}
	before, _ := second.Stores.Events.Read(ctx, id, 0, 0)
	runs.frozen.Store(false)
	close(release)
	if err := a.Shutdown(ctx); err != nil {
		t.Error(err)
	}
	after, _ := second.Stores.Events.Read(ctx, id, 0, 0)
	r, _ := b.GetRun(ctx, id)
	s, _ := second.Stores.Sessions.Get(ctx, session)
	if len(after) != len(before) || r.Status != agentkit.RunFailed || len(s.Turns) != 1 {
		t.Errorf("old executor changed something: %d -> %d events, %s, %d turns", len(before), len(after), r.Status, len(s.Turns))
	}
}
