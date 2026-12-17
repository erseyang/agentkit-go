package agenttest_test

import (
	"context"
	"errors"
	"path/filepath"
	"strings"
	"testing"

	agentkit "go.qbxhub.com/agentkit-go"
	"go.qbxhub.com/agentkit-go/agenttest"
)

func TestRecordAndReplay(t *testing.T) {
	ctx := context.Background()
	add := agentkit.NewTool("add", "加法", func(_ context.Context, in struct{ A, B int }) (int, error) { return in.A + in.B, nil })

	live := agenttest.NewMockScriptedLLM(
		agenttest.ToolReply(agenttest.Call("c1", "add", `{"A":1,"B":2}`)),
		agenttest.TextReply("结果是 ", "3"),
	)
	rec := &agenttest.Recorder{LLM: live, Redact: func(s string) string { return strings.ReplaceAll(s, "13800000000", "***") }}
	ag, _ := agentkit.New("calc", agentkit.WithLLM(rec), agentkit.WithTools(add))
	res, err := ag.Run(ctx, agentkit.RunRequest{Input: "我的手机 13800000000，算 1+2"})
	if err != nil || res.Text() != "结果是 3" {
		t.Fatalf("%v %+v", err, res)
	}

	path := filepath.Join(t.TempDir(), "calc.json")
	if err := rec.Cassette().Save(path); err != nil {
		t.Fatal(err)
	}
	c, err := agenttest.LoadCassette(path)
	if err != nil {
		t.Fatal(err)
	}
	if len(c.Interactions) != 2 || strings.Contains(c.Interactions[0].Request.Messages[0].Text(), "13800000000") {
		t.Fatalf("cassette = %+v", c.Interactions)
	}

	replay := agenttest.NewReplayLLM(c)
	replay.Strict = true
	ag2, _ := agentkit.New("calc", agentkit.WithLLM(replay), agentkit.WithTools(add))
	res, err = ag2.Run(ctx, agentkit.RunRequest{Input: "我的手机 13800000000，算 1+2"})
	if err != nil || res.Text() != "结果是 3" || replay.Remaining() != 0 {
		t.Fatalf("replay: %v %+v", err, res)
	}

	// 工具集合变化时 Strict 回放报错。
	ag3, _ := agentkit.New("calc", agentkit.WithLLM(func() *agenttest.ReplayLLM {
		r := agenttest.NewReplayLLM(c)
		r.Strict = true
		return r
	}()))
	if _, err := ag3.Run(ctx, agentkit.RunRequest{Input: "x"}); !errors.Is(err, agenttest.ErrReplayMismatch) {
		t.Fatalf("expected mismatch, got %v", err)
	}
}

func TestRecorderSampling(t *testing.T) {
	live := agenttest.NewMockScriptedLLM(agenttest.TextReply("a"), agenttest.TextReply("b"))
	rec := &agenttest.Recorder{LLM: live, SampleRate: 0.0000001}
	ag, _ := agentkit.New("x", agentkit.WithLLM(rec))
	for range 2 {
		if _, err := ag.Run(context.Background(), agentkit.RunRequest{Input: "hi"}); err != nil {
			t.Fatal(err)
		}
	}
	if n := len(rec.Cassette().Interactions); n != 0 {
		t.Fatalf("sampled %d interactions at ~0 rate", n)
	}
}
