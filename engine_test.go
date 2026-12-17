package agentkit_test

import (
	"context"
	"errors"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	agentkit "go.qbxhub.com/agentkit-go"
	"go.qbxhub.com/agentkit-go/agenttest"
	"go.qbxhub.com/agentkit-go/core/conversation"
)

type task struct {
	Task string `json:"task"`
}

// ---- 主从多 Agent ----

func TestSubAgentApprovalFlow(t *testing.T) {
	ctx := context.Background()
	var purchases refunds
	purchase := purchases.tool(agentkit.BlockOnApproval())

	procLLM := agenttest.NewMockScriptedLLM(
		agenttest.ToolReply(agenttest.Call("x1", "refund", refundArgs{"PO-1", 10})),
		agenttest.TextReply("采购单已下达"),
	)
	procurement := mustAgent(t, "procurement", agentkit.WithLLM(procLLM), agentkit.WithTools(purchase),
		agentkit.WithPolicy(approveTool("refund", agentkit.ApprovalSync)))
	invLLM := agenttest.NewMockScriptedLLM(agenttest.TextReply("库存充足"))
	inventory := mustAgent(t, "inventory", agentkit.WithLLM(invLLM))

	mainLLM := agenttest.NewMockScriptedLLM(
		agenttest.ToolReply(
			agenttest.Call("p1", "procurement", task{"采购 10 件"}),
			agenttest.Call("p2", "inventory", task{"查库存"}),
		),
		agenttest.ToolReply(agenttest.Call("w1", "wait_for_approvals", "{}")),
		agenttest.TextReply("采购与库存都已处理"),
	)
	var hooked []string
	main := mustAgent(t, "main", agentkit.WithLLM(mainLLM), agentkit.WithBudget(agentkit.Budget{MaxSteps: 20}),
		// 子 Agent 未设置 BeforeResume 时沿用主控的。
		agentkit.WithBeforeResume(func(_ context.Context, info agentkit.BeforeResumeInfo) error {
			hooked = append(hooked, info.Approval.Agent+"/"+info.Approval.ToolName+"/"+info.Principal.Subject)
			return nil
		}),
		agentkit.WithTools(
			agentkit.AsSubAgentTool(procurement, "采购专家"),
			agentkit.AsSubAgentTool(inventory, "库存专家"),
		))

	res, err := main.Run(ctx, agentkit.RunRequest{Input: "补货", Principal: agentkit.Principal{Subject: "alice"}})
	if err != nil {
		t.Fatal(err)
	}
	if res.Status != agentkit.RunWaiting || len(res.ApprovalIDs) != 1 {
		t.Fatalf("main should wait on the child's approval: %+v", res)
	}
	// 兄弟子 Agent 照常完成；挂起的子 Agent 返回占位结果。
	step2 := mainLLM.Requests()[1].Messages
	if !strings.Contains(step2[2].Text(), "pending_approval") || !strings.Contains(step2[3].Text(), "库存充足") {
		t.Fatalf("tool results = %q / %q", step2[2].Text(), step2[3].Text())
	}
	// 子 Agent 的上下文与主会话隔离：只看到任务说明。
	if msgs := procLLM.Requests()[0].Messages; len(msgs) != 1 || msgs[0].Text() != "采购 10 件" {
		t.Errorf("child context = %+v", msgs)
	}

	ap, _ := main.GetApproval(ctx, res.ApprovalIDs[0])
	if ap.Agent != "procurement" || ap.RootRunID != res.RunID || ap.RunID == res.RunID ||
		!slices.Equal(ap.TriggerChain, []string{"main", "procurement"}) {
		t.Fatalf("approval = %+v", ap)
	}
	child, _ := main.GetRun(ctx, ap.RunID)
	if child.ParentID != res.RunID || child.RootID != res.RunID || child.Status != agentkit.RunWaiting {
		t.Fatalf("child run = %+v", child)
	}
	// 子 Agent 的审批事件转发到根运行事件流。
	evs, _ := collectEvents(t, main.Subscribe(ctx, res.RunID, 0))
	var forwarded bool
	for _, ev := range evs {
		if ev.Type == agentkit.EventApprovalRequested && ev.ApprovalID == ap.ID && ev.Agent == "procurement" {
			forwarded = true
		}
	}
	if !forwarded {
		t.Errorf("approval_requested not forwarded to root stream: %v", types(evs))
	}

	if _, err := main.Decide(ctx, ap.ID, agentkit.Decision{Approve: true, Approver: "boss"}); err != nil {
		t.Fatal(err)
	}
	final, err := main.ResumeRun(ctx, res.RunID)
	if err != nil || final.Text() != "采购与库存都已处理" {
		t.Fatalf("%v %+v", err, final)
	}
	if calls := purchases.get(); len(calls) != 1 || calls[0].Info.Approver != "boss" || calls[0].Info.RunID != child.ID {
		t.Fatalf("purchases = %+v", calls)
	}
	if !slices.Equal(hooked, []string{"procurement/refund/alice"}) {
		t.Errorf("BeforeResume calls = %v", hooked)
	}
	if inject := lastUserText(mainLLM, 2); !strings.Contains(inject, "采购单已下达") {
		t.Errorf("child result not injected into main: %s", inject)
	}
	if child, _ = main.GetRun(ctx, ap.RunID); child.Status != agentkit.RunCompleted {
		t.Errorf("child status = %s", child.Status)
	}
}

func TestSubAgentSharesBudget(t *testing.T) {
	lookup := agentkit.NewTool("lookup", "查询", func(context.Context, struct{}) (string, error) { return "ok", nil })
	build := func(maxSteps int) *agentkit.Agent {
		child := mustAgent(t, "child", agentkit.WithTools(lookup), agentkit.WithLLM(agenttest.NewMockScriptedLLM(
			agenttest.ToolReply(agenttest.Call("c1", "lookup", "{}")),
			agenttest.TextReply("child done"),
		)))
		return mustAgent(t, "main", agentkit.WithBudget(agentkit.Budget{MaxSteps: maxSteps}),
			agentkit.WithTools(agentkit.AsSubAgentTool(child, "子任务")),
			agentkit.WithLLM(agenttest.NewMockScriptedLLM(
				agenttest.ToolReply(agenttest.Call("p1", "child", task{"做事"})),
				agenttest.TextReply("main done"),
			)))
	}
	// 父 2 步 + 子 2 步 = 4 步。
	if _, err := build(4).Run(context.Background(), agentkit.RunRequest{Input: "x"}); err != nil {
		t.Fatalf("4 steps should fit: %v", err)
	}
	if _, err := build(3).Run(context.Background(), agentkit.RunRequest{Input: "x"}); !errors.Is(err, agentkit.ErrBudgetExceeded) {
		t.Fatalf("3 steps should exceed: %v", err)
	}
}

// ---- 会话 ----

func TestSessionHistoryAndWaitingGuard(t *testing.T) {
	ctx := context.Background()
	sessions := conversation.NewMemorySessionRepository()
	var rf refunds
	llm := agenttest.NewMockScriptedLLM(
		agenttest.TextReply("你好"),
		agenttest.ToolReply(agenttest.Call("c1", "refund", refundArgs{"SO-1", 1})),
		agenttest.TextReply("退款完成"),
		agenttest.TextReply("还有什么"),
	)
	ag := mustAgent(t, "support", agentkit.WithLLM(llm), agentkit.WithTools(rf.tool(agentkit.BlockOnApproval())),
		agentkit.WithPolicy(approveTool("refund", agentkit.ApprovalSync)),
		agentkit.WithStores(agentkit.Stores{Sessions: sessions}))

	if _, err := ag.Run(ctx, agentkit.RunRequest{SessionID: "s1", Input: "嗨"}); err != nil {
		t.Fatal(err)
	}
	res, err := ag.Run(ctx, agentkit.RunRequest{SessionID: "s1", Input: "退款"})
	if err != nil || res.Status != agentkit.RunWaiting {
		t.Fatalf("%v %+v", err, res)
	}
	// 第二轮带上了第一轮的历史。
	if msgs := llm.Requests()[1].Messages; len(msgs) != 3 || msgs[1].Text() != "你好" {
		t.Fatalf("history = %+v", msgs)
	}
	// 存在挂起运行时拒绝新运行。
	if _, err := ag.Run(ctx, agentkit.RunRequest{SessionID: "s1", Input: "再来"}); !errors.Is(err, agentkit.ErrSessionWaiting) {
		t.Fatalf("want ErrSessionWaiting, got %v", err)
	}
	_, _ = ag.Decide(ctx, res.ApprovalIDs[0], agentkit.Decision{Approve: true})
	if _, err := ag.ResumeRun(ctx, res.RunID); err != nil {
		t.Fatal(err)
	}
	if _, err := ag.Run(ctx, agentkit.RunRequest{SessionID: "s1", Input: "谢谢"}); err != nil {
		t.Fatal(err)
	}

	s, _ := sessions.Get(ctx, "s1")
	if len(s.Turns) != 3 || s.WaitingRunID != "" {
		t.Fatalf("session = %+v", s)
	}
	// 挂起的轮次作为一个完整 Turn 写入：用户输入、工具调用与结果、审批回注、最终回复。
	turn := s.Turns[1]
	if turn.RunID != res.RunID || len(turn.Messages) != 5 || turn.Messages[0].Text() != "退款" ||
		turn.Messages[4].Text() != "退款完成" {
		t.Errorf("turn = %+v", turn)
	}

	if _, err := ag.Run(ctx, agentkit.RunRequest{SessionID: "s1", History: s.Messages(), Input: "x"}); err == nil {
		t.Error("SessionID with History should be rejected")
	}
}

func TestSessionConcurrentRunsConflict(t *testing.T) {
	ctx := context.Background()
	gate := make(chan struct{})
	var entered sync.WaitGroup
	entered.Add(2)
	wait := agentkit.NewTool("wait", "等待", func(context.Context, struct{}) (string, error) {
		entered.Done()
		<-gate
		return "ok", nil
	})
	llm := agenttest.NewMockScriptedLLM(
		agenttest.ToolReply(agenttest.Call("c1", "wait", "{}")),
		agenttest.ToolReply(agenttest.Call("c1", "wait", "{}")),
		agenttest.TextReply("a"),
		agenttest.TextReply("b"),
	)
	ag := mustAgent(t, "a", agentkit.WithLLM(llm), agentkit.WithTools(wait))
	id1, err := ag.Start(ctx, agentkit.RunRequest{SessionID: "s", Input: "1"})
	if err != nil {
		t.Fatal(err)
	}
	id2, err := ag.Start(ctx, agentkit.RunRequest{SessionID: "s", Input: "2"})
	if err != nil {
		t.Fatal(err)
	}
	entered.Wait()
	close(gate)

	var conflicts, completed int
	for _, id := range []string{id1, id2} {
		evs, err := collectEvents(t, ag.Subscribe(ctx, id, 0))
		switch last := evs[len(evs)-1].Type; {
		case last == agentkit.EventRunCompleted:
			completed++
		case errors.Is(err, agentkit.ErrSessionConflict):
			conflicts++
		default:
			t.Errorf("run %s ended with %s: %v", id, last, err)
		}
	}
	if completed != 1 || conflicts != 1 {
		t.Fatalf("completed=%d conflicts=%d", completed, conflicts)
	}
}

// ---- 后台运行与断线续读 ----

func TestStartSubscribeResumeFromSeq(t *testing.T) {
	gate := make(chan struct{})
	slow := agentkit.NewTool("slow", "慢工具", func(context.Context, struct{}) (string, error) {
		<-gate
		return "done", nil
	})
	llm := agenttest.NewMockScriptedLLM(
		agenttest.ToolReply(agenttest.Call("c1", "slow", "{}")),
		agenttest.TextReply("全部", "完成"),
	)
	ag := mustAgent(t, "a", agentkit.WithLLM(llm), agentkit.WithTools(slow), agentkit.WithHeartbeat(10*time.Millisecond))

	// 运行与发起请求的 ctx 解耦：ctx 取消后仍继续。
	reqCtx, cancelReq := context.WithCancel(context.Background())
	id, err := ag.Start(reqCtx, agentkit.RunRequest{Input: "x"})
	cancelReq()
	if err != nil {
		t.Fatal(err)
	}

	// 第一次连接：读到 tool_call 和若干心跳后断开。
	var first []agentkit.StreamEvent
	heartbeats := 0
	for ev, err := range ag.Subscribe(context.Background(), id, 0) {
		if err != nil {
			t.Fatal(err)
		}
		if ev.Type == agentkit.EventHeartbeat {
			heartbeats++
			if heartbeats == 2 {
				break
			}
			continue
		}
		first = append(first, ev)
	}
	if heartbeats != 2 || first[len(first)-1].Type != agentkit.EventToolCall {
		t.Fatalf("first connection: %v heartbeats=%d", types(first), heartbeats)
	}
	close(gate)

	// 断线重连：从最后的序号续读，不丢不重。
	rest, err := collectEvents(t, ag.Subscribe(context.Background(), id, first[len(first)-1].Seq))
	if err != nil {
		t.Fatal(err)
	}
	var all []agentkit.StreamEvent
	for _, ev := range append(first, rest...) {
		if ev.Type != agentkit.EventHeartbeat {
			all = append(all, ev)
		}
	}
	for i, ev := range all {
		if ev.Seq != uint64(i+1) {
			t.Fatalf("seq gap at %d: %v", i, types(all))
		}
	}
	if all[len(all)-1].Type != agentkit.EventRunCompleted || all[len(all)-1].Message.Text() != "全部完成" {
		t.Fatalf("last = %+v", all[len(all)-1])
	}
	// 已完成的运行再次订阅会立即结束。
	if evs, _ := collectEvents(t, ag.Subscribe(context.Background(), id, uint64(len(all)))); len(evs) != 0 {
		t.Errorf("subscribe after end = %v", types(evs))
	}
	if _, err := collectEvents(t, ag.Subscribe(context.Background(), "nope", 0)); !errors.Is(err, agentkit.ErrRunNotFound) {
		t.Errorf("unknown run: %v", err)
	}
}

func TestSubscribeRestoresErrorKind(t *testing.T) {
	llm := agenttest.NewMockScriptedLLM(agenttest.ToolReply(agenttest.Call("c1", "x", "{}")))
	ag := mustAgent(t, "a", agentkit.WithLLM(llm), agentkit.WithBudget(agentkit.Budget{MaxSteps: 1}))
	id, err := ag.Start(context.Background(), agentkit.RunRequest{Input: "x"})
	if err != nil {
		t.Fatal(err)
	}
	evs, err := collectEvents(t, ag.Subscribe(context.Background(), id, 0))
	if !errors.Is(err, agentkit.ErrBudgetExceeded) || evs[len(evs)-1].Type != agentkit.EventRunFailed {
		t.Fatalf("err = %v, events = %v", err, types(evs))
	}
}

func TestCancel(t *testing.T) {
	ctx := context.Background()
	started := make(chan struct{})
	block := agentkit.NewTool("block", "阻塞", func(ctx context.Context, _ struct{}) (string, error) {
		close(started)
		<-ctx.Done()
		return "", ctx.Err()
	})
	ag := mustAgent(t, "a", agentkit.WithTools(block), agentkit.WithLLM(agenttest.NewMockScriptedLLM(
		agenttest.ToolReply(agenttest.Call("c1", "block", "{}")),
	)))
	id, err := ag.Start(ctx, agentkit.RunRequest{Input: "x"})
	if err != nil {
		t.Fatal(err)
	}
	<-started
	if err := ag.Cancel(ctx, id); err != nil {
		t.Fatal(err)
	}
	evs, _ := collectEvents(t, ag.Subscribe(ctx, id, 0))
	if evs[len(evs)-1].Type != agentkit.EventRunCancelled {
		t.Fatalf("events = %v", types(evs))
	}
	if rec, _ := ag.GetRun(ctx, id); rec.Status != agentkit.RunCancelled {
		t.Errorf("status = %s", rec.Status)
	}
	if err := ag.Cancel(ctx, id); !errors.Is(err, agentkit.ErrRunFinished) {
		t.Errorf("cancel twice: %v", err)
	}

	// 挂起中的运行可以直接取消，并解除会话挂起。
	var rf refunds
	ag2 := mustAgent(t, "b", agentkit.WithTools(rf.tool(agentkit.BlockOnApproval())),
		agentkit.WithPolicy(approveTool("refund", agentkit.ApprovalSync)),
		agentkit.WithLLM(agenttest.NewMockScriptedLLM(
			agenttest.ToolReply(agenttest.Call("c1", "refund", refundArgs{"SO", 1})),
			agenttest.TextReply("hi"),
		)))
	res, _ := ag2.Run(ctx, agentkit.RunRequest{SessionID: "s", Input: "x"})
	if err := ag2.Cancel(ctx, res.RunID); err != nil {
		t.Fatal(err)
	}
	if err := ag2.Resume(ctx, res.RunID); !errors.Is(err, agentkit.ErrRunNotWaiting) {
		t.Errorf("resume cancelled: %v", err)
	}
	if _, err := ag2.Run(ctx, agentkit.RunRequest{SessionID: "s", Input: "y"}); err != nil {
		t.Errorf("session should accept runs after cancel: %v", err)
	}
}

func TestShutdownCancelsAfterDeadline(t *testing.T) {
	block := agentkit.NewTool("block", "阻塞", func(ctx context.Context, _ struct{}) (string, error) {
		<-ctx.Done()
		return "", ctx.Err()
	})
	ag := mustAgent(t, "a", agentkit.WithTools(block), agentkit.WithLLM(agenttest.NewMockScriptedLLM(
		agenttest.ToolReply(agenttest.Call("c1", "block", "{}")),
	)))
	id, _ := ag.Start(context.Background(), agentkit.RunRequest{Input: "x"})
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Millisecond)
	defer cancel()
	if err := ag.Shutdown(ctx); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("shutdown: %v", err)
	}
	if rec, _ := ag.GetRun(context.Background(), id); rec.Status != agentkit.RunCancelled {
		t.Errorf("status = %s", rec.Status)
	}
}

// ---- 统一投影：审计（脱敏）与观测 ----

type auditLog struct {
	mu      sync.Mutex
	entries []agentkit.AuditEntry
}

func (a *auditLog) Log(_ context.Context, e agentkit.AuditEntry) error {
	a.mu.Lock()
	a.entries = append(a.entries, e)
	a.mu.Unlock()
	return nil
}

type observer struct {
	mu  sync.Mutex
	evs []agentkit.StreamEvent
}

func (o *observer) OnEvent(_ context.Context, ev agentkit.StreamEvent) {
	o.mu.Lock()
	o.evs = append(o.evs, ev)
	o.mu.Unlock()
}

func TestAuditAndObserverProjection(t *testing.T) {
	ctx := context.Background()
	type loginArgs struct {
		User     string `json:"user"`
		Password string `json:"password"`
	}
	login := agentkit.NewTool("login", "登录", func(context.Context, loginArgs) (string, error) { return "ok", nil },
		agentkit.WithActionKind(agentkit.ActionWrite), agentkit.BlockOnApproval())
	audit, obs := &auditLog{}, &observer{}
	ag := mustAgent(t, "a", agentkit.WithTools(login), agentkit.WithAuditLogger(audit), agentkit.WithObserver(obs),
		agentkit.WithPolicy(approveTool("login", agentkit.ApprovalSync)),
		agentkit.WithLLM(agenttest.NewMockScriptedLLM(
			agenttest.ToolReply(agenttest.Call("c1", "login", loginArgs{"bob", "hunter2"})),
			agenttest.TextReply("done"),
		)))
	res, err := ag.Run(ctx, agentkit.RunRequest{Input: "x", Principal: agentkit.Principal{Subject: "alice"}})
	if err != nil {
		t.Fatal(err)
	}
	_, _ = ag.Decide(ctx, res.ApprovalIDs[0], agentkit.Decision{Approve: true, Approver: "boss"})
	if _, err := ag.ResumeRun(ctx, res.RunID); err != nil {
		t.Fatal(err)
	}

	audit.mu.Lock()
	var actions []string
	for _, e := range audit.entries {
		actions = append(actions, e.Action)
		if e.Principal.Subject != "alice" {
			t.Errorf("audit principal = %+v", e.Principal)
		}
		if args := e.Detail["args"]; strings.Contains(args, "hunter2") || (args != "" && !strings.Contains(args, "***")) {
			t.Errorf("args not redacted: %s", args)
		}
		if e.Action == "approval_decided" && e.Approver != "boss" {
			t.Errorf("approver = %q", e.Approver)
		}
	}
	audit.mu.Unlock()
	for _, want := range []string{"run_started", "tool_call", "approval_requested", "run_waiting", "approval_decided", "run_resumed", "tool_result", "run_completed"} {
		if !slices.Contains(actions, want) {
			t.Errorf("audit missing %s: %v", want, actions)
		}
	}
	if slices.Contains(actions, "text_delta") {
		t.Error("deltas must not be audited")
	}

	// Observer 与事件流看到的是同一份事件。
	first, _ := collectEvents(t, ag.Subscribe(ctx, res.RunID, 0))
	rest, _ := collectEvents(t, ag.Subscribe(ctx, res.RunID, first[len(first)-1].Seq))
	all := append(first, rest...)
	obs.mu.Lock()
	defer obs.mu.Unlock()
	if len(obs.evs) != len(all) {
		t.Fatalf("observer %d events, stream %d", len(obs.evs), len(all))
	}
	for i := range all {
		if obs.evs[i].Seq != all[i].Seq || obs.evs[i].Type != all[i].Type || obs.evs[i].SchemaVersion != 1 {
			t.Errorf("event %d differs: %+v vs %+v", i, obs.evs[i], all[i])
		}
	}
}
