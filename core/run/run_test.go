package run

import (
	"errors"
	"sync"
	"testing"
	"time"
)

func TestStateMachine(t *testing.T) {
	allowed := [][2]Status{
		{StatusRunning, StatusPartiallyWaiting}, {StatusRunning, StatusWaiting}, {StatusRunning, StatusCompleted},
		{StatusRunning, StatusFailed}, {StatusPartiallyWaiting, StatusRunning}, {StatusPartiallyWaiting, StatusWaiting},
		{StatusWaiting, StatusRunning}, {StatusWaiting, StatusExpired}, {StatusWaiting, StatusCancelled},
	}
	for _, tr := range allowed {
		if !CanTransition(tr[0], tr[1]) {
			t.Errorf("%s -> %s should be allowed", tr[0], tr[1])
		}
	}
	denied := [][2]Status{
		{StatusCompleted, StatusRunning}, {StatusWaiting, StatusCompleted}, {StatusFailed, StatusRunning}, {StatusRunning, StatusExpired},
	}
	for _, tr := range denied {
		if CanTransition(tr[0], tr[1]) {
			t.Errorf("%s -> %s should be denied", tr[0], tr[1])
		}
	}

	r := &Run{Status: StatusRunning}
	now := time.Now()
	if err := r.TransitionTo(StatusWaiting, now); err != nil || r.Version != 1 || !r.UpdatedAt.Equal(now) {
		t.Fatalf("transition: %v %+v", err, r)
	}
	if err := r.TransitionTo(StatusCompleted, now); !errors.Is(err, ErrInvalidTransition) || r.Version != 1 {
		t.Fatalf("invalid transition: %v %+v", err, r)
	}
	if !StatusExpired.Terminal() || StatusWaiting.Terminal() {
		t.Error("Terminal() wrong")
	}
}

func TestCallBudgetConcurrent(t *testing.T) {
	b := NewCallBudget(Budget{MaxToolCalls: 50})
	var wg sync.WaitGroup
	var mu sync.Mutex
	exceeded := 0
	for i := 0; i < 100; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			if err := b.TakeToolCall(); errors.Is(err, ErrBudgetExceeded) {
				mu.Lock()
				exceeded++
				mu.Unlock()
			}
		}()
	}
	wg.Wait()
	if exceeded != 50 || b.Used().MaxToolCalls != 100 {
		t.Errorf("exceeded = %d, used = %+v", exceeded, b.Used())
	}
	unlimited := NewCallBudget(Budget{})
	for i := 0; i < 1000; i++ {
		if err := unlimited.TakeStep(); err != nil {
			t.Fatal(err)
		}
	}
}
