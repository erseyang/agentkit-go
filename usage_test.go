package agentkit_test

import (
	"context"
	"errors"
	"io"
	"iter"
	"strings"
	"sync"
	"testing"
	"time"

	agentkit "go.qbxhub.com/agentkit-go"
	"go.qbxhub.com/agentkit-go/agenttest"
	"go.qbxhub.com/agentkit-go/core/conversation"
	"go.qbxhub.com/agentkit-go/port"
)

// ledger 模拟下游记账：接收所有运行（含子运行）的事件。
type ledger struct {
	mu       sync.Mutex
	events   []agentkit.StreamEvent
	subjects map[string]bool
}

func (l *ledger) OnEvent(ctx context.Context, ev agentkit.StreamEvent) {
	l.mu.Lock()
	defer l.mu.Unlock()
	l.events = append(l.events, ev)
	p, _ := agentkit.PrincipalFrom(ctx)
	if l.subjects == nil {
		l.subjects = map[string]bool{}
	}
	l.subjects[p.Subject] = true
}

func (l *ledger) modelCalls() (calls []agentkit.StreamEvent) {
	l.mu.Lock()
	defer l.mu.Unlock()
	for _, ev := range l.events {
		if ev.Type == agentkit.EventModelCall {
			calls = append(calls, ev)
		}
	}
	return calls
}

// check 校验三种统计口径一致，且根运行的自身 / 含子运行累计符合期望。
func (l *ledger) check(t *testing.T, rootID string, own, total agentkit.Usage) {
	t.Helper()
	l.mu.Lock()
	defer l.mu.Unlock()
	var byCall, byRun agentkit.Usage
	last := map[string]agentkit.StreamEvent{}
	callSum := map[string]agentkit.Usage{}
	for _, ev := range l.events {
		if ev.ModelCall != nil {
			byCall = byCall.Add(ev.ModelCall.Usage)
			callSum[ev.RunID] = callSum[ev.RunID].Add(ev.ModelCall.Usage)
		}
		if !ev.Type.Ends() {
			if ev.Usage != nil || ev.TotalUsage != nil {
				t.Errorf("%s must not carry cumulative usage", ev.Type)
			}
			continue
		}
		if ev.Usage == nil || ev.TotalUsage == nil {
			t.Fatalf("%s of %s has no usage", ev.Type, ev.Agent)
		}
		if *ev.Usage != callSum[ev.RunID] {
			t.Errorf("%s of %s: own usage %+v, model calls so far %+v", ev.Type, ev.Agent, *ev.Usage, callSum[ev.RunID])
		}
		last[ev.RunID] = ev
	}
	for _, ev := range last {
		byRun = byRun.Add(*ev.Usage)
	}
	root := last[rootID]
	if root.Usage == nil {
		t.Fatalf("root run %q has no final event", rootID)
	}
	if *root.Usage != own || *root.TotalUsage != total {
		t.Errorf("root usage = %+v / total %+v\nwant         %+v / total %+v", *root.Usage, *root.TotalUsage, own, total)
	}
	if byCall != total || byRun != total {
		t.Errorf("sum of model calls = %+v, sum of runs = %+v, want %+v", byCall, byRun, total)
	}
}

func tokens(prompt, completion int) agentkit.Usage {
	return agentkit.Usage{PromptTokens: prompt, CompletionTokens: completion, CachedTokens: prompt / 2, ReasoningTokens: 1}
}

func with(r agenttest.Reply, u agentkit.Usage) agenttest.Reply { r.Usage = u; return r }

func sum(us ...agentkit.Usage) (s agentkit.Usage) {
	for _, u := range us {
		s = s.Add(u)
	}
	return s
}

func noop(name string) agentkit.Tool {
	return agentkit.NewTool(name, "无操作", func(context.Context, struct{}) (string, error) { return "ok", nil })
}

func TestUsageSuccess(t *testing.T) {
	l := &ledger{}
	u1, u2 := tokens(100, 10), tokens(130, 20)
	ag := mustAgent(t, "a", agentkit.WithObserver(l), agentkit.WithModel("m1"), agentkit.WithTools(noop("f")),
		agentkit.WithLLM(agenttest.NewMockScriptedLLM(
			with(agenttest.ToolReply(agenttest.Call("c1", "f", "{}")), u1), with(agenttest.TextReply("好"), u2))))
	res, err := ag.Run(context.Background(), agentkit.RunRequest{Input: "x", Principal: alice})
	if err != nil {
		t.Fatal(err)
	}
	l.check(t, res.RunID, sum(u1, u2), sum(u1, u2))
	if res.Usage != sum(u1, u2) || res.TotalUsage != sum(u1, u2) {
		t.Errorf("result = %+v / %+v", res.Usage, res.TotalUsage)
	}
	calls := l.modelCalls()
	if len(calls) != 2 {
		t.Fatalf("model calls = %d, want one per step including the last", len(calls))
	}
	for i, want := range []agentkit.Usage{u1, u2} {
		m := calls[i].ModelCall
		if calls[i].Step != i+1 || m.Usage != want || m.Purpose != agentkit.PurposeInference || m.Model != "m1" || m.Error != "" {
			t.Errorf("call %d: step %d %+v", i, calls[i].Step, m)
		}
	}
	if len(l.subjects) != 1 || !l.subjects["alice"] {
		t.Errorf("observer must see the initiator: %v", l.subjects)
	}
}

func TestUsageFailure(t *testing.T) {
	l := &ledger{}
	u1 := tokens(100, 10)
	limited := &port.ProviderError{Provider: "p", StatusCode: 429, Kind: port.ErrorRateLimited}
	ag := mustAgent(t, "a", agentkit.WithObserver(l), agentkit.WithTools(noop("f")),
		agentkit.WithLLM(agenttest.NewMockScriptedLLM(
			with(agenttest.ToolReply(agenttest.Call("c1", "f", "{}")), u1), agenttest.Reply{Err: limited})))
	res, err := ag.Run(context.Background(), agentkit.RunRequest{Input: "x"})
	if !errors.Is(err, agentkit.ErrorRateLimited) {
		t.Fatalf("err = %v", err)
	}
	if res == nil || res.Status != agentkit.RunFailed || res.Usage != u1 || res.TotalUsage != u1 {
		t.Fatalf("result = %+v", res)
	}
	l.check(t, res.RunID, u1, u1) // 被拒绝的请求没有消耗，不估算
	if calls := l.modelCalls(); len(calls) != 2 || calls[1].ModelCall.Error == "" {
		t.Errorf("model calls = %+v", calls)
	}
}

// partialLLM 先按脚本回复，之后输出 text 再执行 then（阻塞、断流等）。
type partialLLM struct {
	*agenttest.MockScriptedLLM
	scripted int
	text     string
	then     func(ctx context.Context) error

	mu sync.Mutex
	n  int
}

func (p *partialLLM) Stream(ctx context.Context, req port.ChatRequest) iter.Seq2[port.ChatChunk, error] {
	p.mu.Lock()
	p.n++
	scripted := p.n <= p.scripted
	p.mu.Unlock()
	if scripted {
		return p.MockScriptedLLM.Stream(ctx, req)
	}
	return func(yield func(port.ChatChunk, error) bool) {
		if p.text != "" && !yield(port.ChatChunk{TextDelta: p.text}, nil) {
			return
		}
		if err := p.then(ctx); err != nil {
			yield(port.ChatChunk{}, err)
		}
	}
}

func untilDone(ctx context.Context) error { <-ctx.Done(); return ctx.Err() }

func TestUsageEstimatedWhenInterrupted(t *testing.T) {
	u1 := tokens(100, 10)
	type result struct {
		text string
		then func(context.Context) error
		stop func(context.Context, *agentkit.Agent, string) // 收到增量后如何中断
		typ  agentkit.EventType
	}
	cut := func(context.Context) error {
		return &port.ProviderError{Provider: "p", StatusCode: 200, Kind: port.ErrorNetwork, Partial: true, Err: io.ErrUnexpectedEOF}
	}
	for name, tt := range map[string]result{
		"cancel":  {strings.Repeat("字", 40), untilDone, func(ctx context.Context, ag *agentkit.Agent, id string) { _ = ag.Cancel(ctx, id) }, agentkit.EventRunCancelled},
		"timeout": {strings.Repeat("字", 40), untilDone, nil, agentkit.EventRunFailed},
		"cut":     {strings.Repeat("字", 40), cut, nil, agentkit.EventRunFailed},
		"missing": {strings.Repeat("字", 40), func(context.Context) error { return nil }, nil, agentkit.EventRunCompleted},
	} {
		t.Run(name, func(t *testing.T) {
			ctx := context.Background()
			l := &ledger{}
			llm := &partialLLM{scripted: 1, text: tt.text, then: tt.then, MockScriptedLLM: agenttest.NewMockScriptedLLM(
				with(agenttest.ToolReply(agenttest.Call("c1", "f", "{}")), u1))}
			ag := mustAgent(t, "a", agentkit.WithObserver(l), agentkit.WithTools(noop("f")), agentkit.WithLLM(llm),
				agentkit.WithRunTimeout(200*time.Millisecond))
			id, err := ag.Start(ctx, agentkit.RunRequest{Input: "x"})
			if err != nil {
				t.Fatal(err)
			}
			var final agentkit.StreamEvent
			for ev := range ag.Subscribe(ctx, id, 0) {
				if ev.Type == agentkit.EventTextDelta && tt.stop != nil {
					tt.stop(ctx, ag, id)
				}
				final = ev
			}
			if final.Type != tt.typ {
				t.Fatalf("final event = %s %s", final.Type, final.Error)
			}
			calls := l.modelCalls()
			if len(calls) != 2 {
				t.Fatalf("model calls = %+v", calls)
			}
			if calls[0].ModelCall.Usage != u1 {
				t.Errorf("reported usage must be kept as is: %+v", calls[0].ModelCall.Usage)
			}
			// 输入以上一步的真实值为基线；输出 120 字节按 3 字节 1 Token 折算。
			est := calls[1].ModelCall.Usage
			if !est.Estimated || est.PromptTokens < u1.PromptTokens || est.PromptTokens > u1.PromptTokens+20 || est.CompletionTokens != 40 {
				t.Errorf("estimate = %+v", est)
			}
			if !final.Usage.Estimated {
				t.Error("cumulative usage must be marked as estimated")
			}
			l.check(t, id, sum(u1, est), sum(u1, est))
		})
	}
}

// 没有产生消耗的失败不估算；取消时即使没有收到增量也要估算输入。
func TestUsageEstimateWithoutOutput(t *testing.T) {
	for name, tt := range map[string]struct {
		then      func(context.Context) error
		estimated bool
	}{
		"refused": {func(context.Context) error { return &port.ProviderError{Kind: port.ErrorNetwork} }, false},
		"timeout": {untilDone, true},
	} {
		ctx, cancel := context.WithTimeout(context.Background(), 30*time.Millisecond)
		defer cancel()
		ag := mustAgent(t, "a", agentkit.WithLLM(&partialLLM{then: tt.then}))
		res, err := ag.Run(ctx, agentkit.RunRequest{Input: "一个问题"})
		if err == nil || res == nil {
			t.Fatalf("%s: res = %v, err = %v", name, res, err)
		}
		if u := res.Usage; u.Estimated != tt.estimated || (u.PromptTokens > 0) != tt.estimated || u.CompletionTokens != 0 {
			t.Errorf("%s: usage = %+v", name, u)
		}
	}
}

func TestUsageBudgetExceeded(t *testing.T) {
	l := &ledger{}
	u1, u2 := tokens(100, 10), tokens(130, 20)
	ag := mustAgent(t, "a", agentkit.WithObserver(l), agentkit.WithTools(noop("f")), agentkit.WithBudget(agentkit.Budget{MaxTokens: 200}),
		agentkit.WithLLM(agenttest.NewMockScriptedLLM(
			with(agenttest.ToolReply(agenttest.Call("c1", "f", "{}")), u1), with(agenttest.TextReply("好"), u2))))
	res, err := ag.Run(context.Background(), agentkit.RunRequest{Input: "x"})
	if !errors.Is(err, agentkit.ErrBudgetExceeded) {
		t.Fatalf("err = %v", err)
	}
	l.check(t, res.RunID, sum(u1, u2), sum(u1, u2)) // 导致超限的那次调用也计入
}

func TestUsageAcrossResume(t *testing.T) {
	ctx := context.Background()
	u1, u2 := tokens(100, 10), tokens(130, 20)
	setup := func(t *testing.T, opts ...agentkit.Option) (*agentkit.Agent, *ledger, *agentkit.Result) {
		l := &ledger{}
		var rf refunds
		ag := mustAgent(t, "a", append([]agentkit.Option{agentkit.WithObserver(l), agentkit.WithTools(rf.tool(agentkit.BlockOnApproval())),
			agentkit.WithPolicy(approveTool("refund", agentkit.ApprovalSync)),
			agentkit.WithLLM(agenttest.NewMockScriptedLLM(
				with(agenttest.ToolReply(agenttest.Call("c1", "refund", refundArgs{"SO", 1})), u1), with(agenttest.TextReply("好"), u2)))}, opts...)...)
		res, err := ag.Run(ctx, agentkit.RunRequest{Input: "x", Principal: alice})
		if err != nil || res.Status != agentkit.RunWaiting {
			t.Fatalf("res = %+v, err = %v", res, err)
		}
		l.check(t, res.RunID, u1, u1)
		return ag, l, res
	}

	t.Run("completed", func(t *testing.T) {
		ag, l, res := setup(t)
		if _, err := ag.Decide(ctx, res.ApprovalIDs[0], agentkit.Decision{Approve: true, Approver: "boss"}); err != nil {
			t.Fatal(err)
		}
		done, err := ag.ResumeRun(ctx, res.RunID)
		if err != nil {
			t.Fatal(err)
		}
		if done.Usage != sum(u1, u2) {
			t.Errorf("usage must continue from the checkpoint: %+v", done.Usage)
		}
		l.check(t, res.RunID, sum(u1, u2), sum(u1, u2))
		if len(l.subjects) != 1 || !l.subjects["alice"] {
			t.Errorf("subjects = %v", l.subjects)
		}
	})
	t.Run("cancelled while waiting", func(t *testing.T) {
		ag, l, res := setup(t)
		if err := ag.Cancel(ctx, res.RunID); err != nil {
			t.Fatal(err)
		}
		l.check(t, res.RunID, u1, u1)
	})
	t.Run("expired", func(t *testing.T) {
		ag, l, res := setup(t, agentkit.WithApprovalTTL(5*time.Millisecond))
		time.Sleep(10 * time.Millisecond)
		if err := ag.Resume(ctx, res.RunID); !errors.Is(err, agentkit.ErrRunExpired) {
			t.Fatal(err)
		}
		l.check(t, res.RunID, u1, u1)
		if last := l.events[len(l.events)-1]; last.Type != agentkit.EventRunExpired {
			t.Errorf("last event = %s", last.Type)
		}
	})
}

// 主控并行调用两个子 Agent：一个内部再委托孙 Agent 并失败，另一个挂起后恢复。
// 挂起前计入父运行的用量在恢复后不能再计一次。
func TestUsageWithSubAgents(t *testing.T) {
	ctx := context.Background()
	l := &ledger{}
	obs := agentkit.WithObserver(l)
	m1, m2, m3, m4 := tokens(1000, 100), tokens(1100, 110), tokens(1200, 120), tokens(1300, 130)
	p1, p2, p3 := tokens(200, 20), tokens(210, 21), tokens(220, 22)
	f1, g1 := tokens(30, 3), tokens(4, 2)

	var rf refunds
	proc := mustAgent(t, "proc", obs, agentkit.WithTools(rf.tool(agentkit.BlockOnApproval())),
		agentkit.WithPolicy(approveTool("refund", agentkit.ApprovalSync)),
		agentkit.WithLLM(agenttest.NewMockScriptedLLM(
			with(agenttest.ToolReply(agenttest.Call("x1", "refund", refundArgs{"PO-1", 1})), p1),
			with(agenttest.ToolReply(agenttest.Call("x2", "refund", refundArgs{"PO-2", 1})), p2),
			with(agenttest.TextReply("已下单"), p3))))
	grand := mustAgent(t, "grand", obs, agentkit.WithLLM(agenttest.NewMockScriptedLLM(with(agenttest.TextReply("好"), g1))))
	flaky := mustAgent(t, "flaky", obs, agentkit.WithTools(agentkit.AsSubAgentTool(grand, "孙")),
		agentkit.WithLLM(agenttest.NewMockScriptedLLM(
			with(agenttest.ToolReply(agenttest.Call("g", "grand", task{"查"})), f1),
			agenttest.Reply{Err: errors.New("boom")})))
	main := mustAgent(t, "main", obs,
		agentkit.WithTools(agentkit.AsSubAgentTool(proc, "采购"), agentkit.AsSubAgentTool(flaky, "不稳定")),
		agentkit.WithLLM(agenttest.NewMockScriptedLLM(
			with(agenttest.ToolReply(agenttest.Call("a", "proc", task{"买"}), agenttest.Call("b", "flaky", task{"查"})), m1),
			with(agenttest.TextReply("等待审批"), m2),
			with(agenttest.TextReply("仍在等待审批"), m3),
			with(agenttest.TextReply("完成"), m4))))

	res, err := main.Run(ctx, agentkit.RunRequest{Input: "补货", Principal: alice})
	if err != nil || res.Status != agentkit.RunWaiting {
		t.Fatalf("res = %+v, err = %v", res, err)
	}
	l.check(t, res.RunID, sum(m1, m2), sum(m1, m2, p1, f1, g1))

	// 第一次恢复：子运行执行后再次挂起；第二次恢复：全部完成。
	approve := func(id string) {
		t.Helper()
		if _, err := main.Decide(ctx, id, agentkit.Decision{Approve: true, Approver: "boss"}); err != nil {
			t.Fatal(err)
		}
	}
	approve(res.ApprovalIDs[0])
	res, err = main.ResumeRun(ctx, res.RunID)
	if err != nil || res.Status != agentkit.RunWaiting {
		t.Fatalf("res = %+v, err = %v", res, err)
	}
	l.check(t, res.RunID, sum(m1, m2, m3), sum(m1, m2, m3, p1, p2, f1, g1))

	approve(res.ApprovalIDs[0])
	res, err = main.ResumeRun(ctx, res.RunID)
	if err != nil || res.Status != agentkit.RunCompleted {
		t.Fatalf("res = %+v, err = %v", res, err)
	}
	total := sum(m1, m2, m3, m4, p1, p2, p3, f1, g1)
	l.check(t, res.RunID, sum(m1, m2, m3, m4), total)
	if res.TotalUsage != total {
		t.Errorf("result total = %+v", res.TotalUsage)
	}
}

// 取消父运行时，执行中的子运行的估算用量也要汇总上来。
func TestUsageCancelDuringSubAgent(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	l := &ledger{}
	m1 := tokens(1000, 100)
	child := mustAgent(t, "child", agentkit.WithObserver(l), agentkit.WithLLM(&partialLLM{text: "abcdef", then: func(ctx context.Context) error {
		cancel()
		return untilDone(ctx)
	}}))
	main := mustAgent(t, "main", agentkit.WithObserver(l), agentkit.WithTools(agentkit.AsSubAgentTool(child, "子")),
		agentkit.WithLLM(agenttest.NewMockScriptedLLM(with(agenttest.ToolReply(agenttest.Call("a", "child", task{"做"})), m1))))
	res, err := main.Run(ctx, agentkit.RunRequest{Input: "x"})
	if !errors.Is(err, context.Canceled) || res == nil || res.Status != agentkit.RunCancelled {
		t.Fatalf("res = %+v, err = %v", res, err)
	}
	calls := l.modelCalls()
	est := calls[len(calls)-1].ModelCall.Usage
	if !est.Estimated || est.CompletionTokens != 2 {
		t.Errorf("estimate = %+v", est)
	}
	l.check(t, res.RunID, m1, sum(m1, est))
	if res.Usage.Estimated || !res.TotalUsage.Estimated {
		t.Errorf("only the total contains an estimate: %+v / %+v", res.Usage, res.TotalUsage)
	}
}

func TestUsageOfSummaryCalls(t *testing.T) {
	ctx := context.Background()
	reply := strings.Repeat("x", 300)
	for name, summary := range map[string]agenttest.Reply{
		"ok":     with(agenttest.TextReply("摘要"), tokens(50, 5)),
		"failed": {Err: errors.New("boom")},
	} {
		l := &ledger{}
		u := tokens(10, 1)
		ag := mustAgent(t, "a", agentkit.WithObserver(l),
			agentkit.WithLLM(agenttest.NewMockScriptedLLM(with(agenttest.TextReply("好"), u))),
			agentkit.WithContextConfig(agentkit.ContextConfig{ContextWindow: 1000, TriggerRatio: 0.6, TargetRatio: 0.5,
				BytesPerToken: 1, SafetyFactor: 1, KeepRecentTurns: 1, Summarizer: agenttest.NewMockScriptedLLM(summary), SummaryModel: "small"}))
		var history []agentkit.Message
		for range 2 {
			history = append(history, conversation.NewText(agentkit.RoleUser, "问"),
				conversation.NewText(agentkit.RoleAssistant, reply))
		}
		res, err := ag.Run(ctx, agentkit.RunRequest{History: history, Input: "x"})
		if err != nil {
			t.Fatal(err)
		}
		want := sum(u, summary.Usage)
		l.check(t, res.RunID, want, want)
		calls := l.modelCalls()
		if len(calls) != 2 || calls[0].ModelCall.Purpose != agentkit.PurposeSummary || calls[0].ModelCall.Model != "small" ||
			(calls[0].ModelCall.Error != "") != (name == "failed") {
			t.Errorf("%s: calls = %+v", name, calls)
		}
	}
}
