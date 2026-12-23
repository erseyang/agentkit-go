package agentkit_test

import (
	"context"
	"errors"
	"sync/atomic"
	"testing"
	"time"

	agentkit "go.qbxhub.com/agentkit-go"
	"go.qbxhub.com/agentkit-go/agenttest"
	"go.qbxhub.com/agentkit-go/core/run"
)

var errSinkDown = errors.New("sink down")

// flakySink 拒绝写入 failOn 返回 true 的事件。
type flakySink struct {
	run.FencedEventSink
	failOn func(run.Event) bool
}

func (s *flakySink) Append(ctx context.Context, ev run.Event) (run.Event, error) {
	if s.failOn(ev) {
		return ev, errSinkDown
	}
	return s.FencedEventSink.Append(ctx, ev)
}

func (s *flakySink) AppendFenced(ctx context.Context, ev run.Event, token int64) (run.Event, error) {
	if s.failOn(ev) {
		return ev, errSinkDown
	}
	return s.FencedEventSink.AppendFenced(ctx, ev, token)
}

// 事件写不进去时运行停止并以失败结束：不再执行工具，不追加会话，也不报告完成。
func TestEventWriteFailureStopsRun(t *testing.T) {
	for name, tc := range map[string]struct {
		failOn agentkit.EventType
		merge  time.Duration
		tools  int32
	}{
		"before tools":   {agentkit.EventToolCall, 0, 0},
		"after tools":    {agentkit.EventToolResult, 0, 1},
		"streamed text":  {agentkit.EventTextDelta, 0, 1},
		"merged text":    {agentkit.EventTextDelta, time.Hour, 1},
		"merged, timer":  {agentkit.EventTextDelta, time.Nanosecond, 1},
		"last model use": {agentkit.EventModelCall, 0, 0},
	} {
		t.Run(name, func(t *testing.T) {
			ctx := context.Background()
			stores := sharedStores()
			mem := stores.Events.(run.FencedEventSink)
			stores.Events = &flakySink{mem, func(ev run.Event) bool { return ev.Type == tc.failOn }}
			var calls atomic.Int32
			tool := agentkit.NewTool("t", "", func(context.Context, struct{}) (string, error) { calls.Add(1); return "ok", nil })
			ag := mustAgent(t, "a", agentkit.WithStores(stores), agentkit.WithTools(tool), agentkit.WithDeltaMerging(tc.merge),
				agentkit.WithLLM(agenttest.NewMockScriptedLLM(agenttest.ToolReply(agenttest.Call("c", "t", struct{}{})), agenttest.TextReply("完成"))))
			res, err := ag.Run(ctx, agentkit.RunRequest{SessionID: "s", Input: "q"})
			if !errors.Is(err, agentkit.ErrEventStore) || res == nil || res.Status != agentkit.RunFailed {
				t.Fatalf("err = %v, result = %+v", err, res)
			}
			if calls.Load() != tc.tools {
				t.Errorf("tool ran %d times, want %d", calls.Load(), tc.tools)
			}
			if r, _ := ag.GetRun(ctx, res.RunID); r.Status != agentkit.RunFailed {
				t.Errorf("status = %s", r.Status)
			}
			if s, _ := stores.Sessions.Get(ctx, "s"); len(s.Turns) != 0 || s.WaitingRunID != "" {
				t.Errorf("session = %+v", s)
			}
			// 断线续读方也能判断原因。
			if ev, err := lastEvent(t, ag, res.RunID); ev.Code != run.CodeEventStore || !errors.Is(err, agentkit.ErrEventStore) {
				t.Errorf("last event = %+v, %v", ev, err)
			}
		})
	}
}

// 结束事件与决策事件短暂失败时重试。
func TestFinalEventRetried(t *testing.T) {
	stores := sharedStores()
	var fails atomic.Int32
	stores.Events = &flakySink{stores.Events.(run.FencedEventSink), func(ev run.Event) bool {
		return ev.Type == agentkit.EventRunCompleted && fails.Add(1) <= 2
	}}
	ag := mustAgent(t, "a", agentkit.WithStores(stores), agentkit.WithLLM(agenttest.NewMockScriptedLLM(agenttest.TextReply("ok"))))
	if res, err := ag.Run(context.Background(), agentkit.RunRequest{Input: "q"}); err != nil || res.Text() != "ok" {
		t.Fatalf("%v %+v", err, res)
	}
}

// 子 Agent 的引用转发不到根运行时，子运行失败而不是悄悄丢失引用。
func TestForwardFailureFailsChild(t *testing.T) {
	stores := sharedStores()
	stores.Events = &flakySink{stores.Events.(run.FencedEventSink), func(ev run.Event) bool {
		return ev.Type == agentkit.EventKnowledgeRetrieved && ev.ChildRunID != ""
	}}
	child := citingAgent(t, "child", agenttest.NewMockScriptedLLM(agenttest.ToolReply(searchCall("k", "x")), agenttest.TextReply("子")), echoRetriever{}, agentkit.RetrieveByTool)
	llm := agenttest.NewMockScriptedLLM(agenttest.ToolReply(agenttest.Call("c", "child", map[string]string{"task": "t"})), agenttest.TextReply("ok"))
	ag := mustAgent(t, "a", agentkit.WithStores(stores), agentkit.WithLLM(llm), agentkit.WithTools(agentkit.AsSubAgentTool(child, "")))
	if _, err := ag.Run(context.Background(), agentkit.RunRequest{Input: "q"}); err != nil {
		t.Fatal(err)
	}
	if got := toolText(llm, "child"); got == "" || got == "子" {
		t.Errorf("parent saw %q, want an error", got)
	}
}
