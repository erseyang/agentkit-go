package agentkit_test

import (
	"context"
	"encoding/json"
	"errors"
	"runtime"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	agentkit "go.qbxhub.com/agentkit-go"
	"go.qbxhub.com/agentkit-go/agenttest"
	"go.qbxhub.com/agentkit-go/domain/conversation"
)

type addArgs struct {
	A int `json:"a"`
	B int `json:"b"`
}

func addTool(calls *atomic.Int32) agentkit.Tool {
	return agentkit.NewTool("add", "两数相加", func(ctx context.Context, in addArgs) (map[string]int, error) {
		calls.Add(1)
		if _, ok := agentkit.IdempotencyKey(ctx); !ok {
			return nil, errors.New("missing idempotency key")
		}
		return map[string]int{"sum": in.A + in.B}, nil
	})
}

func TestRunWithParallelTools(t *testing.T) {
	var calls atomic.Int32
	llm := agenttest.NewMockScriptedLLM(
		agenttest.ToolReply(
			agenttest.Call("c1", "add", addArgs{1, 2}),
			agenttest.Call("c2", "add", addArgs{3, 4}),
		),
		agenttest.TextReply("结果是 ", "3 和 7"),
	)
	ag, err := agentkit.New("t", agentkit.WithLLM(llm), agentkit.WithTools(addTool(&calls)))
	if err != nil {
		t.Fatal(err)
	}
	res, err := ag.Run(context.Background(), agentkit.RunRequest{Input: "算一下"})
	if err != nil {
		t.Fatal(err)
	}
	if res.Text() != "结果是 3 和 7" {
		t.Errorf("text = %q", res.Text())
	}
	if calls.Load() != 2 {
		t.Errorf("tool calls = %d, want 2", calls.Load())
	}
	reqs := llm.Requests()
	if len(reqs) != 2 {
		t.Fatalf("llm requests = %d", len(reqs))
	}
	var toolMsgs []conversation.Message
	for _, m := range reqs[1].Messages {
		if m.Role == conversation.RoleTool {
			toolMsgs = append(toolMsgs, m)
		}
	}
	if len(toolMsgs) != 2 || toolMsgs[0].ToolCallID != "c1" || !strings.Contains(toolMsgs[1].Text(), `"sum":7`) {
		t.Errorf("unexpected tool messages: %+v", toolMsgs)
	}
}

func TestBudgetExceeded(t *testing.T) {
	var calls atomic.Int32
	llm := agenttest.NewMockScriptedLLM(
		agenttest.ToolReply(agenttest.Call("c1", "add", addArgs{1, 1})),
		agenttest.ToolReply(agenttest.Call("c2", "add", addArgs{1, 1})),
	)
	ag, _ := agentkit.New("t", agentkit.WithLLM(llm), agentkit.WithTools(addTool(&calls)),
		agentkit.WithBudget(agentkit.Budget{MaxSteps: 1}))
	_, err := ag.Run(context.Background(), agentkit.RunRequest{Input: "x"})
	if !errors.Is(err, agentkit.ErrBudgetExceeded) {
		t.Fatalf("err = %v, want ErrBudgetExceeded", err)
	}
}

func TestRepeatedErrorFuse(t *testing.T) {
	var n atomic.Int32
	bad := agentkit.NewTool("bad", "总是失败", func(ctx context.Context, in struct{}) (string, error) {
		n.Add(1)
		return "", errors.New("boom")
	})
	replies := []agenttest.Reply{}
	for i := 0; i < 5; i++ {
		replies = append(replies, agenttest.ToolReply(agenttest.Call("c", "bad", "{}")))
	}
	replies = append(replies, agenttest.TextReply("放弃"))
	ag, _ := agentkit.New("t", agentkit.WithLLM(agenttest.NewMockScriptedLLM(replies...)), agentkit.WithTools(bad))
	if _, err := ag.Run(context.Background(), agentkit.RunRequest{Input: "x"}); err != nil {
		t.Fatal(err)
	}
	if n.Load() != 3 {
		t.Errorf("bad tool invoked %d times, want 3 (fuse)", n.Load())
	}
}

func TestBreakReleasesGoroutines(t *testing.T) {
	before := runtime.NumGoroutine()
	slow := agentkit.NewTool("slow", "慢工具", func(ctx context.Context, in struct{}) (string, error) {
		<-ctx.Done()
		return "", ctx.Err()
	})
	for i := 0; i < 20; i++ {
		llm := agenttest.NewMockScriptedLLM(agenttest.TextReply("a", "b", "c"))
		ag, _ := agentkit.New("t", agentkit.WithLLM(llm), agentkit.WithTools(slow))
		for ev := range ag.RunStream(context.Background(), agentkit.RunRequest{Input: "x"}) {
			if ev.Type == agentkit.EventTextDelta {
				break
			}
		}
	}
	time.Sleep(50 * time.Millisecond)
	if after := runtime.NumGoroutine(); after > before {
		t.Errorf("goroutines leaked: before=%d after=%d", before, after)
	}
}

type answer struct {
	City string `json:"city"`
	Temp int    `json:"temp"`
}

func TestGenerateFallbackRetry(t *testing.T) {
	llm := agenttest.NewMockScriptedLLM(
		agenttest.TextReply("不是 JSON"),
		agenttest.TextReply("```json\n{\"city\":\"上海\",\"temp\":21}\n```"),
	)
	ag, _ := agentkit.New("t", agentkit.WithLLM(llm))
	out, err := agentkit.Generate[answer](context.Background(), ag, agentkit.RunRequest{Input: "天气"})
	if err != nil {
		t.Fatal(err)
	}
	if out.City != "上海" || out.Temp != 21 {
		t.Errorf("out = %+v", out)
	}
}

func TestGenerateNative(t *testing.T) {
	llm := agenttest.NewMockScriptedLLM(agenttest.TextReply(`{"city":"北京","temp":5}`))
	llm.Caps.NativeJSONSchema = true
	ag, _ := agentkit.New("t", agentkit.WithLLM(llm))
	out, err := agentkit.Generate[answer](context.Background(), ag, agentkit.RunRequest{Input: "天气"})
	if err != nil {
		t.Fatal(err)
	}
	rf := llm.Requests()[0].ResponseFormat
	if rf == nil || !json.Valid(rf.Schema) {
		t.Fatalf("response format not set: %+v", rf)
	}
	if out.City != "北京" {
		t.Errorf("out = %+v", out)
	}
}
