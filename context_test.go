package agentkit_test

import (
	"context"
	"fmt"
	"strings"
	"testing"

	agentkit "go.qbxhub.com/agentkit-go"
	"go.qbxhub.com/agentkit-go/agenttest"
	"go.qbxhub.com/agentkit-go/core/conversation"
)

func skillProvider(t *testing.T) *agentkit.MemorySkillProvider {
	t.Helper()
	p, err := agentkit.NewMemorySkillProvider(
		agentkit.Skill{Name: "refund_sop", Version: "1", Description: "退款作业指导", Body: "v1 正文"},
		agentkit.Skill{Name: "audit", Version: "1", Description: "审计口径", Body: "审计正文"},
	)
	if err != nil {
		t.Fatal(err)
	}
	return p
}

func toolResults(evs []agentkit.StreamEvent) map[string]string {
	out := map[string]string{}
	for _, ev := range evs {
		if ev.Type == agentkit.EventToolResult {
			out[ev.ToolResult.ToolCallID] = ev.ToolResult.Content
		}
	}
	return out
}

func TestSkillsCatalogAndVersionLock(t *testing.T) {
	ctx := context.Background()
	skills := skillProvider(t)
	publish := agentkit.NewTool("publish", "发布新版 SOP", func(context.Context, struct{}) (string, error) {
		return "ok", skills.Publish(agentkit.Skill{Name: "refund_sop", Version: "2", Description: "退款作业指导", Body: "v2 正文"})
	})
	llm := agenttest.NewMockScriptedLLM(
		agenttest.ToolReply(agenttest.Call("c1", "publish", `{}`)),
		agenttest.ToolReply(agenttest.Call("c2", agentkit.LoadSkillToolName, `{"name":"refund_sop"}`),
			agenttest.Call("c3", agentkit.LoadSkillToolName, `{"name":"nope"}`)),
		agenttest.TextReply("完成"),
		// 第二次运行锁定新版本。
		agenttest.ToolReply(agenttest.Call("d1", agentkit.LoadSkillToolName, `{"name":"refund_sop"}`)),
		agenttest.TextReply("完成"),
	)
	ag := mustAgent(t, "support", agentkit.WithLLM(llm), agentkit.WithSystemPrompt("你是客服。"),
		agentkit.WithSkills(skills), agentkit.WithTools(publish))

	evs, err := collectEvents(t, ag.RunStream(ctx, agentkit.RunRequest{Input: "退款"}))
	if err != nil {
		t.Fatal(err)
	}
	req := llm.Requests()[0]
	sys := req.Messages[0].Text()
	if !strings.HasPrefix(sys, "你是客服。\n\n<skills>") || strings.Index(sys, "- audit: 审计口径") > strings.Index(sys, "- refund_sop: 退款作业指导") {
		t.Fatalf("system prompt = %q", sys)
	}
	var names []string
	for _, s := range req.Tools {
		names = append(names, s.Name)
	}
	if strings.Join(names, ",") != "load_skill,publish" {
		t.Fatalf("tools = %v", names)
	}
	res := toolResults(evs)
	if !strings.Contains(res["c2"], `version="1"`) || !strings.Contains(res["c2"], "v1 正文") {
		t.Fatalf("mid-run publish must not change the locked version: %q", res["c2"])
	}
	if !strings.Contains(res["c3"], "unknown skill") {
		t.Fatalf("unknown skill: %q", res["c3"])
	}
	// 同一运行内系统提示保持不变（前缀稳定）。
	if llm.Requests()[2].Messages[0].Text() != sys {
		t.Fatal("system prompt must stay stable within a run")
	}

	evs, _ = collectEvents(t, ag.RunStream(ctx, agentkit.RunRequest{Input: "再来"}))
	if got := toolResults(evs)["d1"]; !strings.Contains(got, "v2 正文") {
		t.Fatalf("new run must lock the current version: %q", got)
	}
}

func TestSkillVersionLockedAcrossResume(t *testing.T) {
	ctx := context.Background()
	skills := skillProvider(t)
	var rf refunds
	llm := agenttest.NewMockScriptedLLM(
		agenttest.ToolReply(agenttest.Call("c1", "refund", refundArgs{"SO-1", 1})),
		agenttest.ToolReply(agenttest.Call("c2", agentkit.LoadSkillToolName, `{"name":"refund_sop"}`)),
		agenttest.TextReply("完成"),
	)
	ag := mustAgent(t, "support", agentkit.WithLLM(llm), agentkit.WithSkills(skills),
		agentkit.WithTools(rf.tool(agentkit.BlockOnApproval())),
		agentkit.WithPolicy(approveTool("refund", agentkit.ApprovalSync)))

	res, err := ag.Run(ctx, agentkit.RunRequest{Input: "退款"})
	if err != nil || res.Status != agentkit.RunWaiting {
		t.Fatalf("%v %+v", err, res)
	}
	_ = skills.Publish(agentkit.Skill{Name: "refund_sop", Version: "2", Description: "新描述", Body: "v2 正文"})
	if _, err := ag.Decide(ctx, res.ApprovalIDs[0], agentkit.Decision{Approve: true}); err != nil {
		t.Fatal(err)
	}
	evs, err := collectEvents(t, ag.ResumeStream(ctx, res.RunID))
	if err != nil {
		t.Fatal(err)
	}
	if got := toolResults(evs)["c2"]; !strings.Contains(got, "v1 正文") {
		t.Fatalf("resumed run must keep the locked version: %q", got)
	}
	if a, b := llm.Requests()[0].Messages[0].Text(), llm.Requests()[1].Messages[0].Text(); a != b || strings.Contains(b, "新描述") {
		t.Fatal("system prompt must not change across resume")
	}
}

func TestLoadSkillNameReserved(t *testing.T) {
	tool := agentkit.NewTool(agentkit.LoadSkillToolName, "x", func(context.Context, struct{}) (string, error) { return "", nil })
	if _, err := agentkit.New("a", agentkit.WithLLM(agenttest.NewMockScriptedLLM()), agentkit.WithTools(tool)); err == nil {
		t.Fatal("load_skill must be reserved")
	}
}

func TestRuntimeContextKeepsPrefixStable(t *testing.T) {
	ctx := context.Background()
	llm := agenttest.NewMockScriptedLLM(agenttest.TextReply("一"), agenttest.TextReply("二"))
	n := 0
	ag := mustAgent(t, "support", agentkit.WithLLM(llm), agentkit.WithSystemPrompt("你是客服。"),
		agentkit.WithRuntimeContext(func(_ context.Context, p agentkit.Principal) string {
			n++
			return fmt.Sprintf("登录人：%s\n序号：%d", p.Subject, n)
		}))
	for _, in := range []string{"你好", "再见"} {
		if _, err := ag.Run(ctx, agentkit.RunRequest{SessionID: "s1", Input: in, Principal: agentkit.Principal{Subject: "alice"}}); err != nil {
			t.Fatal(err)
		}
	}
	r0, r1 := llm.Requests()[0].Messages, llm.Requests()[1].Messages
	if r0[0].Text() != "你是客服。" || r1[0].Text() != r0[0].Text() {
		t.Fatal("runtime context must not touch the system prompt")
	}
	if got := r0[1].Text(); !strings.HasPrefix(got, "<runtime_context>\n登录人：alice\n序号：1\n</runtime_context>") || !strings.HasSuffix(got, "你好") {
		t.Fatalf("first user message = %q", got)
	}
	// 第二轮：历史原样保留（含第一轮的运行时信息），新的运行时信息只进入本轮。
	if r1[1].Text() != r0[1].Text() || !strings.Contains(r1[3].Text(), "序号：2") {
		t.Fatalf("second request = %+v", r1)
	}
}

func TestToolOutputTruncated(t *testing.T) {
	big := agentkit.NewTool("dump", "导出", func(context.Context, struct{}) (string, error) {
		return strings.Repeat("a", 5000) + "END", nil
	})
	llm := agenttest.NewMockScriptedLLM(agenttest.ToolReply(agenttest.Call("c1", "dump", `{}`)), agenttest.TextReply("ok"))
	ag := mustAgent(t, "a", agentkit.WithLLM(llm), agentkit.WithTools(big),
		agentkit.WithContextConfig(agentkit.ContextConfig{MaxToolOutputBytes: 1000}))
	evs, err := collectEvents(t, ag.RunStream(context.Background(), agentkit.RunRequest{Input: "x"}))
	if err != nil {
		t.Fatal(err)
	}
	got := toolResults(evs)["c1"]
	if len(got) > 1100 || !strings.Contains(got, "已截断") || !strings.HasSuffix(got, "END") {
		t.Fatalf("len=%d %q", len(got), got[len(got)-40:])
	}
}

func TestSessionCompactionAdvancesCursor(t *testing.T) {
	ctx := context.Background()
	sessions := conversation.NewMemorySessionRepository()
	reply := strings.Repeat("x", 300)
	llm := agenttest.NewMockScriptedLLM(
		agenttest.TextReply(reply), agenttest.TextReply(reply), agenttest.TextReply(reply), agenttest.TextReply(reply))
	sum := agenttest.NewMockScriptedLLM(
		agenttest.Reply{Text: []string{"摘要一"}, Usage: agentkit.Usage{PromptTokens: 50, CompletionTokens: 5}},
		agenttest.TextReply("摘要二"))
	ag := mustAgent(t, "support", agentkit.WithLLM(llm),
		agentkit.WithStores(agentkit.Stores{Sessions: sessions}),
		agentkit.WithContextConfig(agentkit.ContextConfig{
			ContextWindow: 1000, TriggerRatio: 0.6, TargetRatio: 0.5,
			BytesPerToken: 1, SafetyFactor: 1, KeepRecentTurns: 1,
			Summarizer: sum, SummaryModel: "small",
		}))

	var compactions []*agentkit.Compaction
	var usage agentkit.Usage
	for i := 1; i <= 3; i++ {
		evs, err := collectEvents(t, ag.RunStream(ctx, agentkit.RunRequest{SessionID: "s1", Input: fmt.Sprintf("第%d个问题", i)}))
		if err != nil {
			t.Fatal(err)
		}
		for _, ev := range evs {
			if ev.Type == agentkit.EventContextCompacted {
				compactions = append(compactions, ev.Compaction)
			}
			if ev.Type == agentkit.EventRunCompleted && i == 3 {
				usage = *ev.Usage
			}
		}
	}
	if len(compactions) != 1 || compactions[0].Level != 2 || compactions[0].Summarized != 1 {
		t.Fatalf("compactions = %+v", compactions)
	}
	if usage.PromptTokens != 50 {
		t.Fatalf("summary usage must be counted: %+v", usage)
	}
	s, _ := sessions.Get(ctx, "s1")
	if len(s.Turns) != 3 || s.SummaryCursor != 1 || s.Summary != "摘要一" {
		t.Fatalf("session = cursor %d summary %q turns %d", s.SummaryCursor, s.Summary, len(s.Turns))
	}
	// 第 3 轮请求：摘要在前，第一轮原文已移出。
	third := llm.Requests()[2].Messages
	if !strings.Contains(third[0].Text(), "摘要一") || strings.Contains(fmt.Sprint(third), "第1个问题") {
		t.Fatalf("third request = %+v", third)
	}

	// 第 4 轮：加载“摘要 + 游标之后的轮次”，再次压缩时增量合并已有摘要。
	if _, err := ag.Run(ctx, agentkit.RunRequest{SessionID: "s1", Input: "第4个问题"}); err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(sum.Requests()[1].Messages[1].Text(), "摘要一") {
		t.Fatal("second summary must merge the previous one")
	}
	s, _ = sessions.Get(ctx, "s1")
	if s.SummaryCursor != 2 || s.Summary != "摘要二" || len(s.Turns) != 4 {
		t.Fatalf("session = cursor %d summary %q", s.SummaryCursor, s.Summary)
	}
	fourth := llm.Requests()[3].Messages
	if !strings.Contains(fourth[0].Text(), "摘要二") || strings.Contains(fmt.Sprint(fourth), "第2个问题") {
		t.Fatalf("fourth request = %+v", fourth)
	}
}

func TestToolSeesInitiatorAfterApproval(t *testing.T) {
	ctx := context.Background()
	var seen []agentkit.Principal
	tool := agentkit.NewTool("refund", "退款", func(ctx context.Context, in refundArgs) (string, error) {
		p, _ := agentkit.PrincipalFrom(ctx)
		seen = append(seen, p)
		return "ok", nil
	}, agentkit.WithActionKind(agentkit.ActionWrite), agentkit.BlockOnApproval())
	llm := agenttest.NewMockScriptedLLM(
		agenttest.ToolReply(agenttest.Call("c1", "refund", refundArgs{"SO-1", 1})),
		agenttest.TextReply("完成"),
	)
	ag := mustAgent(t, "support", agentkit.WithLLM(llm), agentkit.WithTools(tool),
		agentkit.WithPolicy(approveTool("refund", agentkit.ApprovalSync)))
	res, err := ag.Run(ctx, agentkit.RunRequest{Input: "退款", Principal: agentkit.Principal{Subject: "alice", Tenant: "t1"}})
	if err != nil || res.Status != agentkit.RunWaiting {
		t.Fatalf("%v %+v", err, res)
	}
	if _, err := ag.Decide(ctx, res.ApprovalIDs[0], agentkit.Decision{Approve: true, Approver: "boss"}); err != nil {
		t.Fatal(err)
	}
	if _, err := ag.ResumeRun(ctx, res.RunID); err != nil {
		t.Fatal(err)
	}
	if len(seen) != 1 || seen[0].Subject != "alice" || seen[0].Tenant != "t1" {
		t.Fatalf("tool must run as the initiator: %+v", seen)
	}
}
