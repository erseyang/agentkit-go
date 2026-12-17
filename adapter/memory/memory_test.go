package memory

import (
	"context"
	"errors"
	"sync"
	"testing"
	"time"

	"go.qbxhub.com/agentkit-go/domain/approval"
	"go.qbxhub.com/agentkit-go/domain/conversation"
	"go.qbxhub.com/agentkit-go/domain/run"
)

func TestRunRepositoryCAS(t *testing.T) {
	ctx := context.Background()
	repo := NewRunRepository()
	r := &run.Run{ID: "r1", Status: run.StatusRunning}
	if err := repo.Create(ctx, r); err != nil {
		t.Fatal(err)
	}
	if err := repo.Create(ctx, r); !errors.Is(err, run.ErrAlreadyExists) {
		t.Fatalf("duplicate create: %v", err)
	}
	// 返回副本：修改不影响存储。
	tmp, _ := repo.Get(ctx, "r1")
	tmp.Status = run.StatusFailed
	if again, _ := repo.Get(ctx, "r1"); again.Status != run.StatusRunning {
		t.Fatal("Get must return a copy")
	}

	got, _ := repo.Get(ctx, "r1")
	if err := got.Suspend(&run.Checkpoint{Step: 3}, time.Now()); err != nil {
		t.Fatal(err)
	}
	if err := repo.Save(ctx, got, 0); err != nil {
		t.Fatal(err)
	}
	if err := repo.Save(ctx, got, 0); !errors.Is(err, run.ErrVersionConflict) {
		t.Fatalf("stale save: %v", err)
	}

	var wins int
	var mu sync.Mutex
	var wg sync.WaitGroup
	for range 10 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			if c, err := repo.ClaimForResume(ctx, "r1", 1); err == nil {
				mu.Lock()
				wins++
				mu.Unlock()
				if c.Status != run.StatusRunning || c.Checkpoint.Step != 3 {
					t.Errorf("claimed = %+v", c)
				}
			}
		}()
	}
	wg.Wait()
	if wins != 1 {
		t.Fatalf("claims won = %d", wins)
	}
	if _, err := repo.Get(ctx, "nope"); !errors.Is(err, run.ErrNotFound) {
		t.Fatal(err)
	}
}

func TestApprovalAndSessionRepositories(t *testing.T) {
	ctx := context.Background()
	ar := NewApprovalRepository()
	now := time.Now()
	_ = ar.Create(ctx, &approval.Approval{ID: "b", RunID: "child", RootRunID: "root", CreatedAt: now.Add(time.Second)})
	_ = ar.Create(ctx, &approval.Approval{ID: "a", RunID: "root", RootRunID: "root", CreatedAt: now})
	_ = ar.Create(ctx, &approval.Approval{ID: "c", RunID: "other", RootRunID: "other", CreatedAt: now})
	list, _ := ar.ListByRun(ctx, "root")
	if len(list) != 2 || list[0].ID != "a" || list[1].ID != "b" {
		t.Fatalf("ListByRun(root) = %+v", list)
	}
	if list, _ = ar.ListByRun(ctx, "child"); len(list) != 1 {
		t.Fatalf("ListByRun(child) = %+v", list)
	}
	a, _ := ar.Get(ctx, "a")
	a.Version++
	if err := ar.Save(ctx, a, 1); !errors.Is(err, approval.ErrVersionConflict) {
		t.Fatalf("stale save: %v", err)
	}
	if err := ar.Save(ctx, a, 0); err != nil {
		t.Fatal(err)
	}

	sr := NewSessionRepository()
	if _, err := sr.Get(ctx, "s"); !errors.Is(err, conversation.ErrSessionNotFound) {
		t.Fatal(err)
	}
	s := &conversation.Session{ID: "s"}
	_ = sr.Create(ctx, s)
	if err := sr.Create(ctx, s); !errors.Is(err, conversation.ErrSessionExists) {
		t.Fatal(err)
	}
	_ = s.AppendTurn(0, conversation.Turn{})
	if err := sr.Save(ctx, s, 0); err != nil {
		t.Fatal(err)
	}
	if err := sr.Save(ctx, s, 0); !errors.Is(err, conversation.ErrVersionConflict) {
		t.Fatal(err)
	}
}

func TestEventSink(t *testing.T) {
	ctx := context.Background()
	sink := NewEventSink()

	done := make(chan error, 1)
	go func() { done <- sink.Wait(ctx, "r", 0) }()
	time.Sleep(10 * time.Millisecond)
	ev, _ := sink.Append(ctx, run.Event{RunID: "r", Type: run.EventRunStarted})
	if ev.Seq != 1 {
		t.Fatalf("seq = %d", ev.Seq)
	}
	if err := <-done; err != nil {
		t.Fatal(err)
	}
	for range 4 {
		_, _ = sink.Append(ctx, run.Event{RunID: "r", Type: run.EventTextDelta})
	}
	evs, _ := sink.Read(ctx, "r", 2, 2)
	if len(evs) != 2 || evs[0].Seq != 3 || evs[1].Seq != 4 {
		t.Fatalf("read = %+v", evs)
	}
	if evs, _ = sink.Read(ctx, "r", 5, 0); len(evs) != 0 {
		t.Fatalf("read past end = %+v", evs)
	}
	wctx, cancel := context.WithTimeout(ctx, 10*time.Millisecond)
	defer cancel()
	if err := sink.Wait(wctx, "r", 5); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("wait timeout: %v", err)
	}
}

func TestEventSinkRetention(t *testing.T) {
	ctx := context.Background()
	sink := NewEventSink()
	sink.Retention = time.Minute
	clock := time.Now()
	sink.now = func() time.Time { return clock }

	_, _ = sink.Append(ctx, run.Event{RunID: "done", Type: run.EventRunCompleted})
	_, _ = sink.Append(ctx, run.Event{RunID: "waiting", Type: run.EventRunWaiting})
	clock = clock.Add(2 * time.Minute)
	_, _ = sink.Append(ctx, run.Event{RunID: "new", Type: run.EventRunStarted})

	if evs, _ := sink.Read(ctx, "done", 0, 0); len(evs) != 0 {
		t.Error("finished run should be swept")
	}
	if evs, _ := sink.Read(ctx, "waiting", 0, 0); len(evs) != 1 {
		t.Error("waiting run must be kept")
	}
}
