package contextmgr_test

import (
	"context"
	"errors"
	"strings"
	"testing"

	"go.qbxhub.com/agentkit-go/agenttest"
	"go.qbxhub.com/agentkit-go/app/contextmgr"
	"go.qbxhub.com/agentkit-go/core/capability"
	"go.qbxhub.com/agentkit-go/core/conversation"
	"go.qbxhub.com/agentkit-go/core/run"
)

func user(s string) conversation.Message { return conversation.NewText(conversation.RoleUser, s) }
func asst(s string) conversation.Message { return conversation.NewText(conversation.RoleAssistant, s) }

// turn 构造一个带一次工具调用的完整轮次。
func turn(i int, toolOut string) []conversation.Message {
	id := "c" + string(rune('a'+i))
	call := conversation.Message{Role: conversation.RoleAssistant, ToolCalls: []conversation.ToolCall{{ID: id, Name: "query", Arguments: []byte(`{}`)}}}
	return []conversation.Message{
		user("问题" + id), call,
		conversation.NewToolResult(id, "query", toolOut),
		asst("回答" + id),
	}
}

func history(n int, toolOut string) []conversation.Message {
	var out []conversation.Message
	for i := range n {
		out = append(out, turn(i, toolOut)...)
	}
	return out
}

func TestSystemPromptAndAssemble(t *testing.T) {
	sp := contextmgr.SystemPrompt("你是客服。", []run.SkillRef{{Name: "a", Description: "甲"}, {Name: "b", Description: "乙"}})
	if !strings.HasPrefix(sp, "你是客服。\n\n<skills>") || !strings.Contains(sp, "- a: 甲\n- b: 乙\n</skills>") {
		t.Fatalf("%q", sp)
	}
	if contextmgr.SystemPrompt("x", nil) != "x" {
		t.Fatal("no skills: prompt unchanged")
	}
	msgs := contextmgr.Assemble(sp, "摘要", []conversation.Message{user("hi")})
	if len(msgs) != 3 || msgs[0].Role != conversation.RoleSystem || !strings.Contains(msgs[1].Text(), "<conversation_summary>") {
		t.Fatalf("%+v", msgs)
	}
}

func TestTruncateToolOutput(t *testing.T) {
	s := strings.Repeat("中", 100) // 300 字节
	out := contextmgr.TruncateToolOutput(s, 90)
	if !strings.Contains(out, "已截断") || !strings.HasPrefix(out, "中") || !strings.HasSuffix(out, "中") {
		t.Fatalf("%q", out)
	}
	if !utf8Valid(out) {
		t.Fatal("must cut on rune boundaries")
	}
	if contextmgr.TruncateToolOutput("short", 90) != "short" {
		t.Fatal("short output unchanged")
	}
}

func utf8Valid(s string) bool { return strings.ToValidUTF8(s, "�") == s }

func TestEstimatorUsesLastPromptTokens(t *testing.T) {
	cfg := contextmgr.Config{ContextWindow: 1000, BytesPerToken: 1, SafetyFactor: 1}
	est := contextmgr.NewEstimator(cfg, 0)
	msgs := []conversation.Message{user(strings.Repeat("x", 100))}
	full := est.Estimate("", msgs)
	est.Observe(500, 1)
	msgs = append(msgs, asst(strings.Repeat("y", 50)))
	if got := est.Estimate("", msgs); got != 550 {
		t.Fatalf("incremental estimate = %d (full %d)", got, full)
	}
	est.Reset()
	if got := est.Estimate("", msgs); got == 550 {
		t.Fatal("reset must fall back to full estimate")
	}
	if !cfg.Needs(601) || cfg.Needs(600) {
		t.Fatal("trigger at 60%")
	}
}

func TestCompactLevel1Folds(t *testing.T) {
	big := strings.Repeat("x", 3000)
	msgs := history(2, big)
	skill := contextmgr.SkillContent(capability.Skill{Name: "sop", Version: "3", Body: strings.Repeat("步骤", 50)})
	msgs = append(msgs, user("看下 SOP"),
		conversation.Message{Role: conversation.RoleAssistant, ToolCalls: []conversation.ToolCall{{ID: "s1", Name: "load_skill"}}},
		conversation.NewToolResult("s1", "load_skill", skill), asst("好的"))
	current := []conversation.Message{user("本轮"), conversation.NewToolResult("x", "query", big)}
	st := &contextmgr.State{Messages: append(msgs, current...), TurnStart: len(msgs)}

	cfg := contextmgr.Config{ContextWindow: 12000, BytesPerToken: 1, SafetyFactor: 1}
	c := contextmgr.NewCompactor(cfg, contextmgr.NewEstimator(cfg, 0))
	info := c.Compact(context.Background(), st, nil)
	if info == nil || info.Level != 1 || info.Folded != 3 || info.AfterTokens >= info.BeforeTokens {
		t.Fatalf("info = %+v", info)
	}
	if !strings.Contains(st.Messages[2].Text(), "[已归档] 工具 query") {
		t.Fatalf("old tool output not folded: %q", st.Messages[2].Text())
	}
	if !strings.Contains(st.Messages[10].Text(), "Skill 正文（sop@3）已折叠") {
		t.Fatalf("skill body not folded: %q", st.Messages[10].Text())
	}
	if st.Messages[len(st.Messages)-1].Text() != big {
		t.Fatal("current turn must stay untouched")
	}
	// 已折叠后再压缩不会重复处理。
	if again := c.Compact(context.Background(), st, nil); again != nil {
		t.Fatalf("second compaction = %+v", again)
	}
}

func TestCompactLevel2Summarizes(t *testing.T) {
	msgs := history(5, "ok")
	st := &contextmgr.State{Messages: append(msgs, user("本轮")), TurnStart: len(msgs), Summary: "旧摘要"}
	// 每轮 4 条消息，按轮次起点给出边界。
	st.TurnBounds = []int{0, 4, 8, 12, 16}

	sum := agenttest.NewMockScriptedLLM(agenttest.Reply{Text: []string{"## 用户目标\n查询"}, Usage: conversation.Usage{PromptTokens: 7, CompletionTokens: 3}})
	cfg := contextmgr.Config{ContextWindow: 400, BytesPerToken: 1, SafetyFactor: 1, Summarizer: sum, SummaryModel: "small"}
	c := contextmgr.NewCompactor(cfg, contextmgr.NewEstimator(cfg, 0))
	var used conversation.Usage
	info := c.Compact(context.Background(), st, func(m run.ModelCall) error { used = used.Add(m.Usage); return nil })
	if info == nil || info.Level != 2 || info.Summarized != 3 || info.Dropped != 0 {
		t.Fatalf("info = %+v", info)
	}
	if st.Summary != "## 用户目标\n查询" || st.Compacted != 3 || st.TurnStart != 8 || len(st.TurnBounds) != 2 || st.TurnBounds[1] != 4 {
		t.Fatalf("state = %+v", st)
	}
	if used.Total() != 10 {
		t.Fatalf("summary usage = %+v", used)
	}
	req := sum.Requests()[0]
	if req.Model != "small" || !strings.Contains(req.Messages[1].Text(), "旧摘要") || !strings.Contains(req.Messages[1].Text(), "助手调用工具 query") {
		t.Fatalf("summary request = %+v", req)
	}
}

func TestCompactLevel3DropsWhenSummaryFails(t *testing.T) {
	msgs := history(4, "ok")
	st := &contextmgr.State{Messages: append(msgs, user("本轮")), TurnStart: len(msgs)}
	sum := agenttest.NewMockScriptedLLM(agenttest.Reply{Err: errors.New("boom")})
	cfg := contextmgr.Config{ContextWindow: 200, BytesPerToken: 1, SafetyFactor: 1, Summarizer: sum}
	c := contextmgr.NewCompactor(cfg, contextmgr.NewEstimator(cfg, 0))
	info := c.Compact(context.Background(), st, nil)
	if info == nil || info.Level != 3 || info.Dropped == 0 || !strings.Contains(info.Error, "boom") {
		t.Fatalf("info = %+v", info)
	}
	// 裁剪不推进会话游标（Compacted），只记在 Dropped。
	if st.Compacted != 0 || st.Dropped != info.Dropped || st.Messages[st.TurnStart].Text() != "本轮" {
		t.Fatalf("state = %+v", st)
	}
	// 每个保留下来的轮次都以用户消息开头，工具调用与结果成对。
	if st.TurnStart > 0 && st.Messages[0].Role != conversation.RoleUser {
		t.Fatalf("history must start at a turn boundary: %+v", st.Messages[0])
	}
}

func TestCompactNoopUnderTarget(t *testing.T) {
	cfg := contextmgr.Config{ContextWindow: 1 << 20}
	c := contextmgr.NewCompactor(cfg, contextmgr.NewEstimator(cfg, 0))
	st := &contextmgr.State{Messages: history(2, "ok"), TurnStart: 8}
	if info := c.Compact(context.Background(), st, nil); info != nil {
		t.Fatalf("info = %+v", info)
	}
}

func TestSummaryAfterDropAdvancesPastDroppedTurns(t *testing.T) {
	msgs := history(4, "ok")
	st := &contextmgr.State{Messages: append(msgs, user("本轮")), TurnStart: len(msgs), Dropped: 1}
	sum := agenttest.NewMockScriptedLLM(agenttest.TextReply("摘要"))
	cfg := contextmgr.Config{ContextWindow: 400, TargetRatio: 0.5, BytesPerToken: 1, SafetyFactor: 1, Summarizer: sum, KeepRecentTurns: 1}
	c := contextmgr.NewCompactor(cfg, contextmgr.NewEstimator(cfg, 0))
	info := c.Compact(context.Background(), st, nil)
	if info == nil || info.Level != 2 || info.Summarized != 3 {
		t.Fatalf("info = %+v", info)
	}
	// 摘要越过了此前被裁剪的 1 轮：游标推进 1 + 3。
	if st.Compacted != 4 || st.Dropped != 0 {
		t.Fatalf("state compacted=%d dropped=%d", st.Compacted, st.Dropped)
	}
}

func TestCompactFoldsKnowledge(t *testing.T) {
	doc := strings.Repeat("资料", 200)
	first := conversation.Message{Role: conversation.RoleUser, Parts: []conversation.ContentPart{
		conversation.TextPart(contextmgr.RetrievedContext(doc)), conversation.TextPart("问题一"),
	}}
	msgs := []conversation.Message{
		first,
		{Role: conversation.RoleAssistant, ToolCalls: []conversation.ToolCall{{ID: "k1", Name: contextmgr.KnowledgeToolName}}},
		conversation.NewToolResult("k1", contextmgr.KnowledgeToolName, "[1] 来源：kb "+doc),
		asst("回答一"),
	}
	st := &contextmgr.State{Messages: append(msgs, user("本轮")), TurnStart: len(msgs)}
	cfg := contextmgr.Config{ContextWindow: 2000, BytesPerToken: 1, SafetyFactor: 1}
	info := contextmgr.NewCompactor(cfg, contextmgr.NewEstimator(cfg, 0)).Compact(context.Background(), st, nil)
	if info == nil || info.Level != 1 || info.Folded != 2 {
		t.Fatalf("info = %+v", info)
	}
	if p := st.Messages[0].Parts; !strings.Contains(p[0].Text, "知识资料已折叠") || p[1].Text != "问题一" {
		t.Fatalf("user parts = %+v", p)
	}
	if !strings.Contains(st.Messages[2].Text(), "知识检索结果已折叠") {
		t.Fatalf("tool result = %q", st.Messages[2].Text())
	}
	if first.Parts[0].Text == st.Messages[0].Parts[0].Text {
		t.Fatal("folding must not mutate the caller's message parts")
	}
}
