package run

import (
	"context"
	"fmt"
	"strings"
	"sync"
	"testing"
	"time"
)

func dump(evs []Event) string {
	var out []string
	for _, ev := range evs {
		s := string(ev.Type)
		if ev.Delta != "" {
			s += "=" + ev.Delta
		}
		out = append(out, s)
	}
	return strings.Join(out, " ")
}

func TestMergeDeltas(t *testing.T) {
	ctx := context.Background()
	inner := NewMemoryEventSink()
	if MergeDeltas(inner, 0) != EventSink(inner) {
		t.Fatal("must be off by default")
	}
	sink := MergeDeltas(inner, time.Hour) // 只由其他事件触发写出
	add := func(typ EventType, step int, delta string) Event {
		ev, err := sink.Append(ctx, Event{RunID: "r", Type: typ, Step: step, Delta: delta})
		if err != nil {
			t.Fatal(err)
		}
		return ev
	}
	add(EventRunStarted, 0, "")
	add(EventReasoningDelta, 1, "想")
	add(EventReasoningDelta, 1, "一想")
	add(EventTextDelta, 1, "你")
	if ev := add(EventTextDelta, 1, "好"); ev.Seq != 0 || ev.Delta != "好" {
		t.Errorf("buffered append returned %+v", ev)
	}
	add(EventTextDelta, 2, "下一步")
	if ev := add(EventRunCompleted, 2, ""); ev.Seq != 5 {
		t.Errorf("final event seq = %d", ev.Seq)
	}
	evs, _ := sink.Read(ctx, "r", 0, 0)
	if got := dump(evs); got != "run_started reasoning_delta=想一想 text_delta=你好 text_delta=下一步 run_completed" {
		t.Errorf("events = %s", got)
	}
	for i, ev := range evs {
		if ev.Seq != uint64(i+1) {
			t.Errorf("event %d has seq %d", i, ev.Seq)
		}
	}
}

func TestMergeDeltasWindow(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	inner := NewMemoryEventSink()
	sink := MergeDeltas(inner, 20*time.Millisecond).(*fencedMergingSink)
	for _, d := range []string{"a", "b"} {
		_, _ = sink.Append(ctx, Event{RunID: "r", Type: EventTextDelta, Delta: d})
	}
	cancel() // 触发写入的调用方已取消，内容仍要写出
	wctx, stop := context.WithTimeout(context.Background(), 5*time.Second)
	defer stop()
	if err := sink.Wait(wctx, "r", 0); err != nil {
		t.Fatal(err)
	}
	if evs, _ := sink.Read(wctx, "r", 0, 0); dump(evs) != "text_delta=ab" {
		t.Errorf("events = %s", dump(evs))
	}
	for { // 写出后不残留每个运行的状态
		sink.mu.Lock()
		n := len(sink.runs)
		sink.mu.Unlock()
		if n == 0 {
			break
		}
		if wctx.Err() != nil {
			t.Fatalf("%d buffers leaked", n)
		}
		time.Sleep(time.Millisecond)
	}
}

// 并发写入时不丢增量，且每个写入者在其他事件之前的增量都先写出。
func TestMergeDeltasConcurrent(t *testing.T) {
	ctx := context.Background()
	sink := MergeDeltas(NewMemoryEventSink(), time.Millisecond)
	var wg sync.WaitGroup
	for w := range 4 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			agent := fmt.Sprint("a", w)
			for i := range 200 {
				_, _ = sink.Append(ctx, Event{RunID: "r", Agent: agent, Type: EventTextDelta, Delta: "x"})
				if i%50 == 49 {
					_, _ = sink.Append(ctx, Event{RunID: "r", Agent: agent, Type: EventStepCompleted})
				}
			}
		}()
	}
	wg.Wait()
	evs, _ := sink.Read(ctx, "r", 0, 0)
	seen := map[string]int{}
	steps := map[string]int{}
	for _, ev := range evs {
		seen[ev.Agent] += len(ev.Delta)
		if ev.Type == EventStepCompleted {
			if steps[ev.Agent]++; seen[ev.Agent] != 50*steps[ev.Agent] {
				t.Errorf("%s: %d deltas before step %d", ev.Agent, seen[ev.Agent], steps[ev.Agent])
			}
		}
	}
	for a, n := range seen {
		if n != 200 {
			t.Errorf("%s: %d deltas", a, n)
		}
	}
}
