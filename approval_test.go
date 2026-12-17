package agentkit_test

import (
	"context"
	"encoding/json"
	"errors"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	agentkit "go.qbxhub.com/agentkit-go"
	"go.qbxhub.com/agentkit-go/agenttest"
	"go.qbxhub.com/agentkit-go/domain/capability"
)

// ---- 测试替身 ----

type policy struct {
	evaluate func(p agentkit.Principal, call agentkit.ToolCall) agentkit.Verdict
}

func (policy) CanUse(context.Context, agentkit.Principal, agentkit.ToolSpec, agentkit.ActionKind) bool {
	return true
}

func (p policy) Evaluate(_ context.Context, pr agentkit.Principal, call agentkit.ToolCall, _ agentkit.ActionKind) (agentkit.Verdict, error) {
	if p.evaluate == nil {
		return agentkit.Verdict{Kind: agentkit.VerdictAllow}, nil
	}
	return p.evaluate(pr, call), nil
}

// approveTool 让指定工具需要审批。
func approveTool(name string, mode agentkit.ApprovalMode) policy {
	return policy{evaluate: func(_ agentkit.Principal, call agentkit.ToolCall) agentkit.Verdict {
		if call.Name == name {
			return agentkit.Verdict{Kind: agentkit.VerdictRequireApproval, Mode: mode, Reason: "需要主管审批"}
		}
		return agentkit.Verdict{Kind: agentkit.VerdictAllow}
	}}
}

type refundArgs struct {
	Order  string `json:"order"`
	Amount int    `json:"amount"`
}

type refundCall struct {
	Args refundArgs
	Info capability.CallInfo
}

type refunds struct {
	mu    sync.Mutex
	calls []refundCall
}

func (r *refunds) tool(opts ...agentkit.ToolOption) agentkit.Tool {
	return agentkit.NewTool("refund", "退款", func(ctx context.Context, in refundArgs) (string, error) {
		info, _ := capability.CallInfoFrom(ctx)
		r.mu.Lock()
		r.calls = append(r.calls, refundCall{in, info})
		r.mu.Unlock()
		return "refunded " + in.Order, nil
	}, append([]agentkit.ToolOption{agentkit.WithActionKind(agentkit.ActionWrite)}, opts...)...)
}

func (r *refunds) get() []refundCall {
	r.mu.Lock()
	defer r.mu.Unlock()
	return slices.Clone(r.calls)
}

func mustAgent(t *testing.T, name string, opts ...agentkit.Option) *agentkit.Agent {
	t.Helper()
	ag, err := agentkit.New(name, opts...)
	if err != nil {
		t.Fatal(err)
	}
	return ag
}

// lastUserText 返回模型第 i 次请求中最后一条用户消息。
func lastUserText(llm *agenttest.MockScriptedLLM, i int) string {
	msgs := llm.Requests()[i].Messages
	for j := len(msgs) - 1; j >= 0; j-- {
		if msgs[j].Role == agentkit.RoleUser {
			return msgs[j].Text()
		}
	}
	return ""
}

func collectEvents(t *testing.T, seq func(func(agentkit.StreamEvent, error) bool)) ([]agentkit.StreamEvent, error) {
	t.Helper()
	var evs []agentkit.StreamEvent
	var last error
	for ev, err := range seq {
		evs = append(evs, ev)
		last = err
	}
	return evs, last
}

func types(evs []agentkit.StreamEvent) []agentkit.EventType {
	var out []agentkit.EventType
	for _, ev := range evs {
		out = append(out, ev.Type)
	}
	return out
}

// ---- Sync 审批：挂起、改参复核、恢复 ----

func TestSyncApprovalSuspendAndResume(t *testing.T) {
	ctx := context.Background()
	var rf refunds
	llm := agenttest.NewMockScriptedLLM(
		agenttest.ToolReply(agenttest.Call("c1", "refund", refundArgs{"SO-1", 500})),
		agenttest.TextReply("已退款"),
	)
	ag := mustAgent(t, "support",
		agentkit.WithLLM(llm),
		agentkit.WithTools(rf.tool(agentkit.BlockOnApproval())),
		agentkit.WithPolicy(approveTool("refund", agentkit.ApprovalSync)),
	)

	res, err := ag.Run(ctx, agentkit.RunRequest{Input: "退款", Principal: agentkit.Principal{Subject: "alice"}})
	if err != nil {
		t.Fatal(err)
	}
	if res.Status != agentkit.RunWaiting || len(res.ApprovalIDs) != 1 || len(rf.get()) != 0 {
		t.Fatalf("want waiting with 1 approval and no refund, got %+v calls=%d", res, len(rf.get()))
	}
	if len(llm.Requests()) != 1 {
		t.Fatalf("BlockOnApproval should suspend without another model call, got %d calls", len(llm.Requests()))
	}
	rec, _ := ag.GetRun(ctx, res.RunID)
	if rec.Status != agentkit.RunWaiting || rec.Checkpoint == nil {
		t.Fatalf("run record = %+v", rec)
	}

	apID := res.ApprovalIDs[0]
	ap, _ := ag.GetApproval(ctx, apID)
	if ap.Mode != agentkit.ApprovalSync || ap.ToolName != "refund" || ap.Reason != "需要主管审批" ||
		!slices.Equal(ap.TriggerChain, []string{"support"}) {
		t.Fatalf("approval = %+v", ap)
	}

	// 未决策时不能恢复。
	if err := ag.Resume(ctx, res.RunID); !errors.Is(err, agentkit.ErrApprovalsPending) {
		t.Fatalf("resume before decision: %v", err)
	}
	// 修改后的参数必须符合 Schema。
	if _, err := ag.Decide(ctx, apID, agentkit.Decision{Approve: true, ModifiedArgs: json.RawMessage(`{"order":"SO-1","amount":"many"}`)}); !errors.Is(err, agentkit.ErrInvalidModifiedArgs) {
		t.Fatalf("invalid modified args: %v", err)
	}
	if _, err := ag.Decide(ctx, apID, agentkit.Decision{Approve: true, Approver: "boss", Comment: "只退 300",
		ModifiedArgs: json.RawMessage(`{"order":"SO-1","amount":300}`)}); err != nil {
		t.Fatal(err)
	}
	if _, err := ag.Decide(ctx, apID, agentkit.Decision{Approve: false}); !errors.Is(err, agentkit.ErrAlreadyDecided) {
		t.Fatalf("second decision: %v", err)
	}

	final, err := ag.ResumeRun(ctx, res.RunID)
	if err != nil {
		t.Fatal(err)
	}
	if final.Status != agentkit.RunCompleted || final.Text() != "已退款" {
		t.Fatalf("final = %+v", final)
	}
	calls := rf.get()
	if len(calls) != 1 || calls[0].Args.Amount != 300 || calls[0].Info.Approver != "boss" ||
		calls[0].Info.IdempotencyKey() != res.RunID+":c1" {
		t.Fatalf("refund calls = %+v", calls)
	}
	inject := lastUserText(llm, 1)
	for _, want := range []string{`"status": "approved"`, `"approver": "boss"`, `"args_modified": true`, "只退 300", "refunded SO-1"} {
		if !strings.Contains(inject, want) {
			t.Errorf("injected message missing %q:\n%s", want, inject)
		}
	}
	ap, _ = ag.GetApproval(ctx, apID)
	if !ap.Executed || ap.Result != "refunded SO-1" {
		t.Errorf("approval result not recorded: %+v", ap)
	}
	if err := ag.Resume(ctx, res.RunID); !errors.Is(err, agentkit.ErrRunNotWaiting) {
		t.Errorf("resume completed run: %v", err)
	}

	// 整条事件流按序号连续，包含挂起与恢复。
	evs, err := collectEvents(t, ag.Subscribe(ctx, res.RunID, 0))
	if err != nil {
		t.Fatal(err)
	}
	for i, ev := range evs {
		if ev.Seq != uint64(i+1) {
			t.Fatalf("event %d has seq %d", i, ev.Seq)
		}
	}
	got := types(evs)
	if !slices.Contains(got, agentkit.EventApprovalRequested) || got[len(got)-1] != agentkit.EventRunWaiting {
		t.Errorf("first segment = %v", got)
	}
	evs2, _ := collectEvents(t, ag.Subscribe(ctx, res.RunID, evs[len(evs)-1].Seq))
	got2 := types(evs2)
	if !slices.Contains(got2, agentkit.EventApprovalDecided) || !slices.Contains(got2, agentkit.EventRunResumed) ||
		got2[len(got2)-1] != agentkit.EventRunCompleted {
		t.Errorf("second segment = %v", got2)
	}
}

func TestSyncApprovalRejected(t *testing.T) {
	ctx := context.Background()
	var rf refunds
	llm := agenttest.NewMockScriptedLLM(
		agenttest.ToolReply(agenttest.Call("c1", "refund", refundArgs{"SO-1", 500})),
		agenttest.TextReply("退款被拒绝"),
	)
	ag := mustAgent(t, "support", agentkit.WithLLM(llm), agentkit.WithTools(rf.tool(agentkit.BlockOnApproval())),
		agentkit.WithPolicy(approveTool("refund", "")))
	res, err := ag.Run(ctx, agentkit.RunRequest{Input: "退款"})
	if err != nil || res.Status != agentkit.RunWaiting {
		t.Fatalf("%v %+v", err, res)
	}
	// 未指定模式时，BlockOnApproval 的工具默认走 Sync。
	if ap, _ := ag.GetApproval(ctx, res.ApprovalIDs[0]); ap.Mode != agentkit.ApprovalSync {
		t.Fatalf("mode = %s", ap.Mode)
	}
	if _, err := ag.Decide(ctx, res.ApprovalIDs[0], agentkit.Decision{Approver: "boss", Comment: "金额异常"}); err != nil {
		t.Fatal(err)
	}
	final, err := ag.ResumeRun(ctx, res.RunID)
	if err != nil || final.Status != agentkit.RunCompleted {
		t.Fatalf("%v %+v", err, final)
	}
	if len(rf.get()) != 0 {
		t.Error("rejected refund must not run")
	}
	if inject := lastUserText(llm, 1); !strings.Contains(inject, `"status": "rejected"`) || !strings.Contains(inject, "金额异常") {
		t.Errorf("inject = %s", inject)
	}
}

func TestResumeIsClaimedOnce(t *testing.T) {
	ctx := context.Background()
	var rf refunds
	llm := agenttest.NewMockScriptedLLM(
		agenttest.ToolReply(agenttest.Call("c1", "refund", refundArgs{"SO-1", 1})),
		agenttest.TextReply("ok"),
	)
	ag := mustAgent(t, "support", agentkit.WithLLM(llm), agentkit.WithTools(rf.tool(agentkit.BlockOnApproval())),
		agentkit.WithPolicy(approveTool("refund", agentkit.ApprovalSync)))
	res, _ := ag.Run(ctx, agentkit.RunRequest{Input: "x"})
	if _, err := ag.Decide(ctx, res.ApprovalIDs[0], agentkit.Decision{Approve: true}); err != nil {
		t.Fatal(err)
	}

	var ok, conflict atomic.Int32
	var wg sync.WaitGroup
	for range 8 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			switch err := ag.Resume(ctx, res.RunID); {
			case err == nil:
				ok.Add(1)
			case errors.Is(err, agentkit.ErrResumeConflict), errors.Is(err, agentkit.ErrRunNotWaiting):
				conflict.Add(1)
			default:
				t.Error(err)
			}
		}()
	}
	wg.Wait()
	if err := ag.Shutdown(ctx); err != nil {
		t.Fatal(err)
	}
	if ok.Load() != 1 || conflict.Load() != 7 || len(rf.get()) != 1 {
		t.Fatalf("ok=%d conflict=%d refunds=%d", ok.Load(), conflict.Load(), len(rf.get()))
	}
	if rec, _ := ag.GetRun(ctx, res.RunID); rec.Status != agentkit.RunCompleted {
		t.Errorf("status = %s", rec.Status)
	}
}

func TestModifiedArgsRecheckedByPolicy(t *testing.T) {
	ctx := context.Background()
	var rf refunds
	var seen []agentkit.Principal
	var mu sync.Mutex
	pol := policy{evaluate: func(p agentkit.Principal, call agentkit.ToolCall) agentkit.Verdict {
		mu.Lock()
		seen = append(seen, p)
		mu.Unlock()
		var a refundArgs
		_ = json.Unmarshal(call.Arguments, &a)
		if a.Amount > 1000 {
			return agentkit.Verdict{Kind: agentkit.VerdictDeny, Reason: "超过上限"}
		}
		return agentkit.Verdict{Kind: agentkit.VerdictRequireApproval, Mode: agentkit.ApprovalSync}
	}}
	llm := agenttest.NewMockScriptedLLM(
		agenttest.ToolReply(agenttest.Call("c1", "refund", refundArgs{"SO-1", 100})),
		agenttest.TextReply("done"),
	)
	ag := mustAgent(t, "support", agentkit.WithLLM(llm), agentkit.WithTools(rf.tool(agentkit.BlockOnApproval())), agentkit.WithPolicy(pol))
	res, _ := ag.Run(ctx, agentkit.RunRequest{Input: "x", Principal: agentkit.Principal{Subject: "alice", Roles: []string{"support"}}})
	if _, err := ag.Decide(ctx, res.ApprovalIDs[0], agentkit.Decision{Approve: true, Approver: "boss",
		ModifiedArgs: json.RawMessage(`{"order":"SO-1","amount":5000}`)}); err != nil {
		t.Fatal(err)
	}
	if _, err := ag.ResumeRun(ctx, res.RunID); err != nil {
		t.Fatal(err)
	}
	if len(rf.get()) != 0 {
		t.Fatal("modified args over the limit must be denied")
	}
	if inject := lastUserText(llm, 1); !strings.Contains(inject, "超过上限") {
		t.Errorf("inject = %s", inject)
	}
	// 复核时按发起人（而非审批人）身份评估。
	mu.Lock()
	defer mu.Unlock()
	if len(seen) != 2 || seen[1].Subject != "alice" {
		t.Errorf("policy saw principals %+v", seen)
	}
}

func TestBeforeResumeHookAborts(t *testing.T) {
	ctx := context.Background()
	var rf refunds
	llm := agenttest.NewMockScriptedLLM(
		agenttest.ToolReply(agenttest.Call("c1", "refund", refundArgs{"SO-1", 1})),
		agenttest.TextReply("ok"),
	)
	ag := mustAgent(t, "support", agentkit.WithLLM(llm), agentkit.WithTools(rf.tool(agentkit.BlockOnApproval())),
		agentkit.WithPolicy(approveTool("refund", agentkit.ApprovalSync)),
		agentkit.WithBeforeResume(func(_ context.Context, info agentkit.BeforeResumeInfo) error {
			return errors.New("订单状态已变化：" + info.Approval.ToolName)
		}))
	res, _ := ag.Run(ctx, agentkit.RunRequest{Input: "x"})
	_, _ = ag.Decide(ctx, res.ApprovalIDs[0], agentkit.Decision{Approve: true})
	if _, err := ag.ResumeRun(ctx, res.RunID); err != nil {
		t.Fatal(err)
	}
	if len(rf.get()) != 0 {
		t.Fatal("hook error must prevent execution")
	}
	if inject := lastUserText(llm, 1); !strings.Contains(inject, "订单状态已变化") {
		t.Errorf("inject = %s", inject)
	}
}

func TestApprovalTTLExpiresRun(t *testing.T) {
	ctx := context.Background()
	var rf refunds
	sid := "sess-ttl"
	llm := agenttest.NewMockScriptedLLM(agenttest.ToolReply(agenttest.Call("c1", "refund", refundArgs{"SO-1", 1})))
	ag := mustAgent(t, "support", agentkit.WithLLM(llm), agentkit.WithTools(rf.tool(agentkit.BlockOnApproval())),
		agentkit.WithPolicy(approveTool("refund", agentkit.ApprovalSync)), agentkit.WithApprovalTTL(10*time.Millisecond))
	res, err := ag.Run(ctx, agentkit.RunRequest{SessionID: sid, Input: "x"})
	if err != nil || res.Status != agentkit.RunWaiting {
		t.Fatalf("%v %+v", err, res)
	}
	time.Sleep(20 * time.Millisecond)
	if _, err := ag.Decide(ctx, res.ApprovalIDs[0], agentkit.Decision{Approve: true}); !errors.Is(err, agentkit.ErrApprovalExpired) {
		t.Fatalf("decide expired: %v", err)
	}
	if err := ag.Resume(ctx, res.RunID); !errors.Is(err, agentkit.ErrRunExpired) {
		t.Fatalf("resume: %v", err)
	}
	if rec, _ := ag.GetRun(ctx, res.RunID); rec.Status != agentkit.RunExpired {
		t.Errorf("status = %s", rec.Status)
	}
	evs, _ := collectEvents(t, ag.Subscribe(ctx, res.RunID, 0))
	if last := evs[len(evs)-1].Type; last != agentkit.EventRunWaiting {
		t.Errorf("first segment ends with %s", last)
	}
	evs, _ = collectEvents(t, ag.Subscribe(ctx, res.RunID, evs[len(evs)-1].Seq))
	if last := evs[len(evs)-1].Type; last != agentkit.EventRunExpired {
		t.Errorf("after waiting: %v", types(evs))
	}
}

// ---- Async 审批：批准即执行，运行不挂起 ----

func TestAsyncApprovalExecutesOnDecide(t *testing.T) {
	ctx := context.Background()
	var rf refunds
	llm := agenttest.NewMockScriptedLLM(
		agenttest.ToolReply(agenttest.Call("c1", "refund", refundArgs{"SO-9", 20})),
		agenttest.TextReply("已提交审批"),
	)
	ag := mustAgent(t, "support", agentkit.WithLLM(llm), agentkit.WithTools(rf.tool()),
		agentkit.WithPolicy(approveTool("refund", "")))
	res, err := ag.Run(ctx, agentkit.RunRequest{Input: "x", Principal: agentkit.Principal{Subject: "alice"}})
	if err != nil || res.Status != agentkit.RunCompleted {
		t.Fatalf("%v %+v", err, res)
	}
	aps, _ := ag.ListApprovals(ctx, res.RunID)
	if len(aps) != 1 || aps[0].Mode != agentkit.ApprovalAsync || len(rf.get()) != 0 {
		t.Fatalf("approvals = %+v", aps)
	}
	if !strings.Contains(llm.Requests()[1].Messages[2].Text(), "approval_submitted") {
		t.Errorf("tool result = %s", llm.Requests()[1].Messages[2].Text())
	}

	ap, err := ag.Decide(ctx, aps[0].ID, agentkit.Decision{Approve: true, Approver: "boss"})
	if err != nil {
		t.Fatal(err)
	}
	calls := rf.get()
	if len(calls) != 1 || calls[0].Info.Approver != "boss" || calls[0].Info.IdempotencyKey() != res.RunID+":c1" {
		t.Fatalf("calls = %+v", calls)
	}
	if !ap.Executed || ap.Result != "refunded SO-9" {
		t.Errorf("approval = %+v", ap)
	}
	// 决策与执行结果追加在同一事件流的完成事件之后，按序号续读即可看到。
	evs, _ := collectEvents(t, ag.Subscribe(ctx, res.RunID, 0))
	evs, _ = collectEvents(t, ag.Subscribe(ctx, res.RunID, evs[len(evs)-1].Seq))
	if got := types(evs); !slices.Equal(got, []agentkit.EventType{agentkit.EventApprovalDecided, agentkit.EventToolResult}) {
		t.Errorf("events after completion = %v", got)
	}
}

// ---- wait_for_approvals 与阶段性结论 ----

func TestWaitForApprovalsAndStageConclusion(t *testing.T) {
	ctx := context.Background()
	var rf refunds
	lookup := agentkit.NewTool("lookup", "查询", func(context.Context, struct{}) (string, error) { return "库存 5", nil })

	t.Run("wait_for_approvals", func(t *testing.T) {
		llm := agenttest.NewMockScriptedLLM(
			agenttest.ToolReply(agenttest.Call("c1", "refund", refundArgs{"SO-1", 1}), agenttest.Call("c2", "lookup", "{}")),
			agenttest.ToolReply(agenttest.Call("c3", "wait_for_approvals", "{}")),
			agenttest.TextReply("全部完成"),
		)
		ag := mustAgent(t, "a", agentkit.WithLLM(llm), agentkit.WithTools(rf.tool(), lookup),
			agentkit.WithPolicy(approveTool("refund", agentkit.ApprovalSync)))
		res, err := ag.Run(ctx, agentkit.RunRequest{Input: "x"})
		if err != nil || res.Status != agentkit.RunWaiting || len(res.ApprovalIDs) != 1 {
			t.Fatalf("%v %+v", err, res)
		}
		// 无依赖分支（lookup）照常执行。
		if !strings.Contains(llm.Requests()[1].Messages[3].Text(), "库存 5") {
			t.Errorf("lookup result missing: %+v", llm.Requests()[1].Messages)
		}
		_, _ = ag.Decide(ctx, res.ApprovalIDs[0], agentkit.Decision{Approve: true})
		final, err := ag.ResumeRun(ctx, res.RunID)
		if err != nil || final.Text() != "全部完成" {
			t.Fatalf("%v %+v", err, final)
		}
	})

	t.Run("stage conclusion", func(t *testing.T) {
		llm := agenttest.NewMockScriptedLLM(
			agenttest.ToolReply(agenttest.Call("c1", "refund", refundArgs{"SO-1", 1})),
			agenttest.TextReply("退款审批中，其余事项已处理"),
			agenttest.TextReply("退款也已完成"),
		)
		ag := mustAgent(t, "a", agentkit.WithLLM(llm), agentkit.WithTools(rf.tool()),
			agentkit.WithPolicy(approveTool("refund", agentkit.ApprovalSync)))
		res, err := ag.Run(ctx, agentkit.RunRequest{Input: "x"})
		if err != nil || res.Status != agentkit.RunWaiting || res.Text() != "退款审批中，其余事项已处理" {
			t.Fatalf("%v %+v", err, res)
		}
		_, _ = ag.Decide(ctx, res.ApprovalIDs[0], agentkit.Decision{Approve: true})
		final, err := ag.ResumeRun(ctx, res.RunID)
		if err != nil || final.Text() != "退款也已完成" {
			t.Fatalf("%v %+v", err, final)
		}
	})
}
