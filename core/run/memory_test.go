package run

import (
	"context"
	"errors"
	"sync"
	"testing"
	"time"
)

func TestMemoryRepositoryCAS(t *testing.T) {
	ctx := context.Background()
	repo := NewMemoryRepository()
	r := &Run{ID: "r1", Status: StatusRunning}
	if err := repo.Create(ctx, r); err != nil {
		t.Fatal(err)
	}
	if err := repo.Create(ctx, r); !errors.Is(err, ErrAlreadyExists) {
		t.Fatalf("duplicate create: %v", err)
	}
	// 返回副本：修改不影响存储。
	tmp, _ := repo.Get(ctx, "r1")
	tmp.Status = StatusFailed
	if again, _ := repo.Get(ctx, "r1"); again.Status != StatusRunning {
		t.Fatal("Get must return a copy")
	}

	got, _ := repo.Get(ctx, "r1")
	if err := got.Suspend(&Checkpoint{Step: 3}, time.Now()); err != nil {
		t.Fatal(err)
	}
	if err := repo.Save(ctx, got, 0); err != nil {
		t.Fatal(err)
	}
	if err := repo.Save(ctx, got, 0); !errors.Is(err, ErrVersionConflict) {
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
				if c.Status != StatusRunning || c.Checkpoint.Step != 3 {
					t.Errorf("claimed = %+v", c)
				}
			}
		}()
	}
	wg.Wait()
	if wins != 1 {
		t.Fatalf("claims won = %d", wins)
	}
	if _, err := repo.Get(ctx, "nope"); !errors.Is(err, ErrNotFound) {
		t.Fatal(err)
	}
}

func TestMemoryEventSink(t *testing.T) {
	ctx := context.Background()
	sink := NewMemoryEventSink()

	done := make(chan error, 1)
	go func() { done <- sink.Wait(ctx, "r", 0) }()
	time.Sleep(10 * time.Millisecond)
	ev, _ := sink.Append(ctx, Event{RunID: "r", Type: EventRunStarted})
	if ev.Seq != 1 {
		t.Fatalf("seq = %d", ev.Seq)
	}
	if err := <-done; err != nil {
		t.Fatal(err)
	}
	for range 4 {
		_, _ = sink.Append(ctx, Event{RunID: "r", Type: EventTextDelta})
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

func TestMemoryEventSinkRetention(t *testing.T) {
	ctx := context.Background()
	sink := NewMemoryEventSink()
	sink.Retention = time.Minute
	clock := time.Now()
	sink.now = func() time.Time { return clock }

	_, _ = sink.Append(ctx, Event{RunID: "done", Type: EventRunCompleted})
	_, _ = sink.Append(ctx, Event{RunID: "waiting", Type: EventRunWaiting})
	clock = clock.Add(2 * time.Minute)
	_, _ = sink.Append(ctx, Event{RunID: "new", Type: EventRunStarted})

	if evs, _ := sink.Read(ctx, "done", 0, 0); len(evs) != 0 {
		t.Error("finished run should be swept")
	}
	if evs, _ := sink.Read(ctx, "waiting", 0, 0); len(evs) != 1 {
		t.Error("waiting run must be kept")
	}
}
