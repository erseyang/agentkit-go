package agentkit_test

import (
	"context"
	"testing"
	"time"

	agentkit "go.qbxhub.com/agentkit-go"
	"go.qbxhub.com/agentkit-go/agenttest"
	"go.qbxhub.com/agentkit-go/core/run"
)

// slowEnd 延迟写入结束事件，放大“状态已结束、结束事件未写入”的间隔。
type slowEnd struct{ run.EventSink }

func (s slowEnd) Append(ctx context.Context, ev run.Event) (run.Event, error) {
	if ev.Type.Ends() {
		time.Sleep(100 * time.Millisecond)
	}
	return s.EventSink.Append(ctx, ev)
}

// 订阅者不会因为先看到运行已结束而漏掉结束事件；已读过结束事件的订阅立即返回。
func TestSubscribeWaitsForFinalEvent(t *testing.T) {
	ctx := context.Background()
	ag := mustAgent(t, "a", agentkit.WithLLM(agenttest.NewMockScriptedLLM(agenttest.TextReply("好"))),
		agentkit.WithStores(agentkit.Stores{Events: slowEnd{run.NewMemoryEventSink()}}))
	id, err := ag.Start(ctx, agentkit.RunRequest{Input: "x"})
	if err != nil {
		t.Fatal(err)
	}
	for { // 等到状态已结束而结束事件尚未写入
		if r, err := ag.GetRun(ctx, id); err != nil {
			t.Fatal(err)
		} else if r.Status.Terminal() {
			break
		}
		time.Sleep(time.Millisecond)
	}
	evs, err := collectEvents(t, ag.Subscribe(ctx, id, 0))
	if err != nil || len(evs) == 0 || evs[len(evs)-1].Type != agentkit.EventRunCompleted {
		t.Fatalf("events = %v, err = %v", types(evs), err)
	}
	start := time.Now()
	if evs, err := collectEvents(t, ag.Subscribe(ctx, id, evs[len(evs)-1].Seq)); err != nil || len(evs) != 0 {
		t.Errorf("events after the end = %v, %v", types(evs), err)
	}
	if d := time.Since(start); d > time.Second {
		t.Errorf("subscribing after the end took %s", d)
	}
}
