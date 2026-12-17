package otel_test

import (
	"context"
	"testing"

	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/codes"
	sdkmetric "go.opentelemetry.io/otel/sdk/metric"
	"go.opentelemetry.io/otel/sdk/metric/metricdata"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/sdk/trace/tracetest"

	agentkit "go.qbxhub.com/agentkit-go"
	"go.qbxhub.com/agentkit-go/agenttest"
	agentotel "go.qbxhub.com/agentkit-go/contrib/otel"
)

type syncPolicy struct{}

func (syncPolicy) CanUse(context.Context, agentkit.Principal, agentkit.ToolSpec, agentkit.ActionKind) bool {
	return true
}

func (syncPolicy) Evaluate(_ context.Context, _ agentkit.Principal, call agentkit.ToolCall, _ agentkit.ActionKind) (agentkit.Verdict, error) {
	if call.Name == "refund" {
		return agentkit.Verdict{Kind: agentkit.VerdictRequireApproval, Mode: agentkit.ApprovalSync}, nil
	}
	return agentkit.Verdict{Kind: agentkit.VerdictAllow}, nil
}

func setup(t *testing.T) (*agentotel.Observer, *tracetest.SpanRecorder, *sdkmetric.ManualReader) {
	t.Helper()
	rec := tracetest.NewSpanRecorder()
	tp := sdktrace.NewTracerProvider(sdktrace.WithSpanProcessor(rec))
	reader := sdkmetric.NewManualReader()
	mp := sdkmetric.NewMeterProvider(sdkmetric.WithReader(reader))
	obs, err := agentotel.New(agentotel.Config{TracerProvider: tp, MeterProvider: mp, System: "test"})
	if err != nil {
		t.Fatal(err)
	}
	return obs, rec, reader
}

func attr(s sdktrace.ReadOnlySpan, key string) attribute.Value {
	for _, kv := range s.Attributes() {
		if string(kv.Key) == key {
			return kv.Value
		}
	}
	return attribute.Value{}
}

func TestSpansAcrossApprovalResume(t *testing.T) {
	ctx := context.Background()
	obs, rec, reader := setup(t)
	refund := agentkit.NewTool("refund", "退款", func(context.Context, struct{ Order string }) (string, error) { return "ok", nil },
		agentkit.WithActionKind(agentkit.ActionWrite), agentkit.BlockOnApproval())
	llm := agenttest.NewMockScriptedLLM(
		agenttest.ToolReply(agenttest.Call("c1", "refund", `{"Order":"SO-1"}`)),
		agenttest.Reply{Text: []string{"已退款"}, Usage: agentkit.Usage{PromptTokens: 100, CompletionTokens: 20, CachedTokens: 60}},
	)
	ag, err := agentkit.New("support", agentkit.WithLLM(llm), agentkit.WithTools(refund),
		agentkit.WithPolicy(syncPolicy{}), agentkit.WithObserver(obs))
	if err != nil {
		t.Fatal(err)
	}
	res, err := ag.Run(ctx, agentkit.RunRequest{Input: "退款"})
	if err != nil || res.Status != agentkit.RunWaiting {
		t.Fatalf("%v %+v", err, res)
	}
	if _, err := ag.Decide(ctx, res.ApprovalIDs[0], agentkit.Decision{Approve: true}); err != nil {
		t.Fatal(err)
	}
	if _, err := ag.ResumeRun(ctx, res.RunID); err != nil {
		t.Fatal(err)
	}

	var runs, tools []sdktrace.ReadOnlySpan
	for _, s := range rec.Ended() {
		switch s.Name() {
		case "invoke_agent support":
			runs = append(runs, s)
		case "execute_tool refund":
			tools = append(tools, s)
		}
	}
	if len(runs) != 2 || len(tools) != 1 {
		t.Fatalf("spans: runs=%d tools=%d", len(runs), len(tools))
	}
	first, second := runs[0], runs[1]
	if attr(first, "agentkit.run.status").AsString() != "run_waiting" || attr(second, "agentkit.run.status").AsString() != "run_completed" {
		t.Fatal("segment statuses")
	}
	if len(second.Links()) != 1 || second.Links()[0].SpanContext.SpanID() != first.SpanContext().SpanID() {
		t.Fatalf("resumed segment must link to the suspended one: %+v", second.Links())
	}
	if tools[0].Parent().SpanID() != first.SpanContext().SpanID() {
		t.Fatal("tool span must be a child of the run span")
	}
	if attr(second, "gen_ai.usage.input_tokens").AsInt64() != 100 || attr(second, "gen_ai.system").AsString() != "test" {
		t.Fatalf("usage attrs: %v", second.Attributes())
	}
	var approvalEvent bool
	for _, e := range first.Events() {
		approvalEvent = approvalEvent || e.Name == "approval_requested"
	}
	if !approvalEvent {
		t.Fatal("approval event missing")
	}
	// 不采集原文：属性中不应出现工具参数或回复内容。
	for _, s := range rec.Ended() {
		for _, kv := range s.Attributes() {
			if v := kv.Value.Emit(); v == "已退款" || v == `{"Order":"SO-1"}` {
				t.Fatalf("content leaked into %s: %s", s.Name(), kv.Key)
			}
		}
	}

	var rm metricdata.ResourceMetrics
	if err := reader.Collect(ctx, &rm); err != nil {
		t.Fatal(err)
	}
	found := map[string]bool{}
	for _, sm := range rm.ScopeMetrics {
		for _, m := range sm.Metrics {
			found[m.Name] = true
			if m.Name == "agentkit.approvals" {
				if sum := m.Data.(metricdata.Sum[int64]); sum.DataPoints[0].Value != 1 {
					t.Fatalf("approvals = %+v", sum.DataPoints)
				}
			}
		}
	}
	for _, name := range []string{"gen_ai.client.operation.duration", "gen_ai.client.token.usage", "agentkit.run.steps",
		"agentkit.tool.duration", "agentkit.approvals", "agentkit.time_to_first_token"} {
		if !found[name] {
			t.Errorf("metric %s missing (have %v)", name, found)
		}
	}
}

func TestSubAgentSpanNestedUnderParentTool(t *testing.T) {
	ctx := context.Background()
	obs, rec, _ := setup(t)
	child, _ := agentkit.New("inventory", agentkit.WithObserver(obs),
		agentkit.WithLLM(agenttest.NewMockScriptedLLM(agenttest.TextReply("库存 5"))))
	parent, _ := agentkit.New("coordinator", agentkit.WithObserver(obs),
		agentkit.WithTools(agentkit.AsSubAgentTool(child, "查库存")),
		agentkit.WithLLM(agenttest.NewMockScriptedLLM(
			agenttest.ToolReply(agenttest.Call("c1", "inventory", `{"task":"查 A 的库存"}`)),
			agenttest.Reply{Err: nil, Text: []string{"好"}})))
	if _, err := parent.Run(ctx, agentkit.RunRequest{Input: "x"}); err != nil {
		t.Fatal(err)
	}
	spans := map[string]sdktrace.ReadOnlySpan{}
	for _, s := range rec.Ended() {
		spans[s.Name()] = s
	}
	tool, childRun, root := spans["execute_tool inventory"], spans["invoke_agent inventory"], spans["invoke_agent coordinator"]
	if tool == nil || childRun == nil || root == nil {
		t.Fatalf("spans = %v", spans)
	}
	if childRun.Parent().SpanID() != tool.SpanContext().SpanID() || childRun.SpanContext().TraceID() != root.SpanContext().TraceID() {
		t.Fatal("child run span must nest under the parent tool span in the same trace")
	}
}

func TestFailedRunMarksError(t *testing.T) {
	obs, rec, _ := setup(t)
	ag, _ := agentkit.New("a", agentkit.WithObserver(obs), agentkit.WithLLM(agenttest.NewMockScriptedLLM()))
	if _, err := ag.Run(context.Background(), agentkit.RunRequest{Input: "x"}); err == nil {
		t.Fatal("expected failure")
	}
	s := rec.Ended()[0]
	if s.Status().Code != codes.Error {
		t.Fatalf("status = %+v", s.Status())
	}
}
