package agentkit_test

import (
	"context"
	"errors"
	"sync"
	"testing"

	agentkit "go.qbxhub.com/agentkit-go"
	"go.qbxhub.com/agentkit-go/agenttest"
	"go.qbxhub.com/agentkit-go/core/conversation"
	"go.qbxhub.com/agentkit-go/core/run"
)

var errStorage = errors.New("storage unavailable")

// flakyRuns 在保存指定 Agent 的指定状态时失败若干次。
type flakyRuns struct {
	run.Repository
	agent  string
	status run.Status
	// lost 表示写入其实已生效，只是没有收到确认（如提交后断开连接）。
	lost bool

	mu       sync.Mutex
	failures int
}

func (f *flakyRuns) Save(ctx context.Context, r *run.Run, expected int64) error {
	f.mu.Lock()
	fail := r.AgentName == f.agent && r.Status == f.status && f.failures > 0
	if fail {
		f.failures--
	}
	f.mu.Unlock()
	if !fail {
		return f.Repository.Save(ctx, r, expected)
	}
	if f.lost {
		if err := f.Repository.Save(ctx, r, expected); err != nil {
			return err
		}
	}
	return errStorage
}

func approvalAgent(t *testing.T, name string, rf *refunds, replies ...agenttest.Reply) func(opts ...agentkit.Option) *agentkit.Agent {
	return func(opts ...agentkit.Option) *agentkit.Agent {
		return mustAgent(t, name, append([]agentkit.Option{
			agentkit.WithTools(rf.tool(agentkit.BlockOnApproval())), agentkit.WithPolicy(approveTool("refund", agentkit.ApprovalSync)),
			agentkit.WithLLM(agenttest.NewMockScriptedLLM(replies...))}, opts...)...)
	}
}

// 挂起状态短暂保存失败时重试；已生效但未收到确认的写入不会被当成冲突。
func TestSuspendRetriesSave(t *testing.T) {
	for name, lost := range map[string]bool{"not written": false, "written but unconfirmed": true} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			ctx := context.Background()
			var rf refunds
			runs := &flakyRuns{Repository: run.NewMemoryRepository(), agent: "a", status: run.StatusWaiting, failures: 2, lost: lost}
			if lost {
				runs.failures = 1
			}
			ag := approvalAgent(t, "a", &rf, agenttest.ToolReply(agenttest.Call("c1", "refund", refundArgs{"SO", 1})), agenttest.TextReply("好"))(
				agentkit.WithStores(agentkit.Stores{Runs: runs}))
			res, err := ag.Run(ctx, agentkit.RunRequest{SessionID: "s", Input: "x"})
			if err != nil || res.Status != agentkit.RunWaiting {
				t.Fatalf("res = %+v, err = %v", res, err)
			}
			if _, err := ag.Decide(ctx, res.ApprovalIDs[0], agentkit.Decision{Approve: true}); err != nil {
				t.Fatal(err)
			}
			if res, err = ag.ResumeRun(ctx, res.RunID); err != nil || res.Text() != "好" || len(rf.get()) != 1 {
				t.Errorf("res = %+v, err = %v, refunds = %v", res, err, rf.get())
			}
		})
	}
}

// 挂起状态始终保存不了时，必须报告失败而不是等待审批，且会话可以继续使用。
func TestSuspendSaveFailureIsReported(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	var rf refunds
	runs := &flakyRuns{Repository: run.NewMemoryRepository(), agent: "a", status: run.StatusWaiting, failures: 100}
	ag := approvalAgent(t, "a", &rf,
		with(agenttest.ToolReply(agenttest.Call("c1", "refund", refundArgs{"SO", 1})), tokens(100, 10)), agenttest.TextReply("好"))(
		agentkit.WithStores(agentkit.Stores{Runs: runs}))
	evs, err := collectEvents(t, ag.RunStream(ctx, agentkit.RunRequest{SessionID: "s", Input: "x"}))
	if !errors.Is(err, errStorage) {
		t.Fatalf("err = %v, events = %v", err, types(evs))
	}
	last := evs[len(evs)-1]
	if last.Type != agentkit.EventRunFailed || last.Usage == nil || *last.Usage != tokens(100, 10) {
		t.Errorf("last event = %+v", last)
	}
	if rec, _ := ag.GetRun(ctx, last.RunID); rec.Status != agentkit.RunFailed {
		t.Errorf("stored status = %s", rec.Status)
	}
	if _, err := ag.Run(ctx, agentkit.RunRequest{SessionID: "s", Input: "y"}); err != nil {
		t.Errorf("session must accept new runs: %v", err)
	}
}

// 子运行的挂起状态保存不了时，父运行收到工具错误并继续，而不是等待一个无法恢复的子运行。
func TestSubAgentSuspendSaveFailure(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	var rf refunds
	runs := &flakyRuns{Repository: run.NewMemoryRepository(), agent: "child", status: run.StatusWaiting, failures: 100}
	child := approvalAgent(t, "child", &rf, agenttest.ToolReply(agenttest.Call("c1", "refund", refundArgs{"SO", 1})))()
	main := mustAgent(t, "main", agentkit.WithStores(agentkit.Stores{Runs: runs}), agentkit.WithTools(agentkit.AsSubAgentTool(child, "子")),
		agentkit.WithLLM(agenttest.NewMockScriptedLLM(
			agenttest.ToolReply(agenttest.Call("m1", "child", task{"退款"})), agenttest.TextReply("子任务失败"))))
	evs, err := collectEvents(t, main.RunStream(ctx, agentkit.RunRequest{Input: "x"}))
	if err != nil {
		t.Fatal(err)
	}
	if last := evs[len(evs)-1]; last.Type != agentkit.EventRunCompleted {
		t.Errorf("events = %v", types(evs))
	}
	for _, ev := range evs {
		if ev.Type == agentkit.EventToolResult && !ev.ToolResult.IsError {
			t.Errorf("tool result = %+v", ev.ToolResult)
		}
	}
}

// 恢复后的运行失败时，会话上的挂起标记要清除，否则该会话再也无法使用。
func TestFailedResumeReleasesSession(t *testing.T) {
	ctx := context.Background()
	sessions := conversation.NewMemorySessionRepository()
	var rf refunds
	ag := approvalAgent(t, "a", &rf, agenttest.ToolReply(agenttest.Call("c1", "refund", refundArgs{"SO", 1})),
		agenttest.Reply{Err: errors.New("boom")}, agenttest.TextReply("好"))(agentkit.WithStores(agentkit.Stores{Sessions: sessions}))
	res, err := ag.Run(ctx, agentkit.RunRequest{SessionID: "s", Input: "x"})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := ag.Decide(ctx, res.ApprovalIDs[0], agentkit.Decision{Approve: true}); err != nil {
		t.Fatal(err)
	}
	if _, err := ag.ResumeRun(ctx, res.RunID); err == nil {
		t.Fatal("resume must fail")
	}
	if s, _ := sessions.Get(ctx, "s"); s.WaitingRunID != "" {
		t.Errorf("session still waits for %s", s.WaitingRunID)
	}
	if _, err := ag.Run(ctx, agentkit.RunRequest{SessionID: "s", Input: "y"}); err != nil {
		t.Errorf("session must accept new runs: %v", err)
	}
}
