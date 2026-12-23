package agentkit_test

import (
	"context"
	"iter"
	"slices"
	"strings"
	"sync"
	"testing"

	agentkit "go.qbxhub.com/agentkit-go"
	"go.qbxhub.com/agentkit-go/agenttest"
	"go.qbxhub.com/agentkit-go/core/conversation"
	"go.qbxhub.com/agentkit-go/port"
)

var (
	alice = agentkit.Principal{Subject: "alice", Tenant: "t1"}
	// bossCtx 模拟带有其他身份（如审批人）的外部请求。
	bossCtx = agentkit.WithPrincipal(context.Background(), agentkit.Principal{Subject: "boss"})
)

// principalProbe 记录各扩展点从 ctx 读到的身份。
type principalProbe struct {
	mu   sync.Mutex
	seen map[string][]string // 扩展点 → 依次读到的 Subject
}

func (p *principalProbe) record(ctx context.Context, point string) {
	who, ok := agentkit.PrincipalFrom(ctx)
	if !ok {
		who.Subject = "<none>"
	}
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.seen == nil {
		p.seen = map[string][]string{}
	}
	p.seen[point] = append(p.seen[point], who.Subject)
}

// reset 清空记录，用于只检查恢复之后的阶段。
func (p *principalProbe) reset() {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.seen = nil
}

// wantAlice 要求这些扩展点都被调用过，且所有记录都是发起人。
func (p *principalProbe) wantAlice(t *testing.T, points ...string) {
	t.Helper()
	p.mu.Lock()
	defer p.mu.Unlock()
	for _, pt := range points {
		if len(p.seen[pt]) == 0 {
			t.Errorf("%s was not called", pt)
		}
	}
	for pt, subjects := range p.seen {
		if slices.ContainsFunc(subjects, func(s string) bool { return s != "alice" }) {
			t.Errorf("%s saw %v, want only alice", pt, subjects)
		}
	}
}

type probeLLM struct {
	agentkit.LLM
	p     *principalProbe
	point string
}

func (l probeLLM) Stream(ctx context.Context, req port.ChatRequest) iter.Seq2[port.ChatChunk, error] {
	l.p.record(ctx, l.point)
	return l.LLM.Stream(ctx, req)
}

type probeRetriever struct{ p *principalProbe }

func (r probeRetriever) Retrieve(ctx context.Context, _ agentkit.KnowledgeQuery) ([]agentkit.Chunk, error) {
	r.p.record(ctx, "retriever")
	return nil, nil
}

type probeSkills struct {
	agentkit.SkillProvider
	p *principalProbe
}

func (s probeSkills) Catalog(ctx context.Context) ([]agentkit.Skill, error) {
	s.p.record(ctx, "skill_catalog")
	return s.SkillProvider.Catalog(ctx)
}

func (s probeSkills) Load(ctx context.Context, name, version string) (agentkit.Skill, error) {
	s.p.record(ctx, "skill_load")
	return s.SkillProvider.Load(ctx, name, version)
}

type probePolicy struct {
	policy
	p *principalProbe
}

func (g probePolicy) CanUse(ctx context.Context, pr agentkit.Principal, spec agentkit.ToolSpec, kind agentkit.ActionKind) bool {
	g.p.record(ctx, "can_use")
	return g.policy.CanUse(ctx, pr, spec, kind)
}

func (g probePolicy) Evaluate(ctx context.Context, pr agentkit.Principal, call agentkit.ToolCall, kind agentkit.ActionKind) (agentkit.Verdict, error) {
	g.p.record(ctx, "evaluate")
	return g.policy.Evaluate(ctx, pr, call, kind)
}

// probeAgent 创建所有扩展点都带记录的 Agent，refund 工具需要审批。
func probeAgent(t *testing.T, p *principalProbe, name string, mode agentkit.ApprovalMode, replies ...agenttest.Reply) *agentkit.Agent {
	t.Helper()
	opts := []agentkit.ToolOption{agentkit.WithActionKind(agentkit.ActionWrite)}
	if mode == agentkit.ApprovalSync {
		opts = append(opts, agentkit.BlockOnApproval())
	}
	refund := agentkit.NewTool("refund", "退款", func(ctx context.Context, _ refundArgs) (string, error) {
		p.record(ctx, "tool")
		return "ok", nil
	}, opts...)
	return mustAgent(t, name,
		agentkit.WithLLM(probeLLM{agenttest.NewMockScriptedLLM(replies...), p, "llm"}),
		agentkit.WithTools(refund),
		agentkit.WithPolicy(probePolicy{approveTool("refund", mode), p}),
		agentkit.WithSkills(probeSkills{skillProvider(t), p}),
		agentkit.WithKnowledge(agentkit.KnowledgeConfig{Retriever: probeRetriever{p}, Mode: agentkit.RetrieveBoth}),
		agentkit.WithBeforeResume(func(ctx context.Context, _ agentkit.BeforeResumeInfo) error {
			p.record(ctx, "before_resume")
			return nil
		}),
	)
}

func callRefund() agenttest.Reply {
	return agenttest.ToolReply(agenttest.Call("c1", "refund", refundArgs{"SO-1", 1}))
}

// lookups 是同时检索知识库并读取 Skill 的一步。
func lookups() agenttest.Reply {
	return agenttest.ToolReply(
		agenttest.Call("k1", "knowledge_search", map[string]string{"query": "退款"}),
		agenttest.Call("k2", "load_skill", map[string]string{"name": "audit"}))
}

// approveModified 由审批人改参批准，使 PolicyEngine 在执行前再次复核。
func approveModified(t *testing.T, ag *agentkit.Agent, id string) {
	t.Helper()
	if _, err := ag.Decide(bossCtx, id, agentkit.Decision{Approve: true, Approver: "boss", ModifiedArgs: []byte(`{"order":"SO-1","amount":2}`)}); err != nil {
		t.Fatal(err)
	}
}

func TestInitiatorInContextOnStartAndRunStream(t *testing.T) {
	req := agentkit.RunRequest{Input: "x", Principal: alice}
	for name, start := range map[string]func(*agentkit.Agent) iter.Seq2[agentkit.StreamEvent, error]{
		"Start": func(ag *agentkit.Agent) iter.Seq2[agentkit.StreamEvent, error] {
			id, err := ag.Start(bossCtx, req)
			if err != nil {
				t.Fatal(err)
			}
			return ag.Subscribe(bossCtx, id, 0)
		},
		"RunStream": func(ag *agentkit.Agent) iter.Seq2[agentkit.StreamEvent, error] { return ag.RunStream(bossCtx, req) },
	} {
		t.Run(name, func(t *testing.T) {
			p := &principalProbe{}
			ag := probeAgent(t, p, "a", agentkit.ApprovalSync, lookups(), agenttest.TextReply("完成"))
			if _, err := collectEvents(t, start(ag)); err != nil {
				t.Fatal(err)
			}
			p.wantAlice(t, "llm", "retriever", "skill_catalog", "skill_load", "can_use")
			if n := len(p.seen["retriever"]); n != 2 {
				t.Errorf("retriever calls = %d, want auto + tool", n)
			}
		})
	}
}

func TestInitiatorInContextOnResume(t *testing.T) {
	p := &principalProbe{}
	ag := probeAgent(t, p, "a", agentkit.ApprovalSync, callRefund(), lookups(), agenttest.TextReply("完成"))
	res, err := ag.Run(bossCtx, agentkit.RunRequest{Input: "x", Principal: alice})
	if err != nil || res.Status != agentkit.RunWaiting {
		t.Fatalf("%v %+v", err, res)
	}
	p.wantAlice(t, "evaluate")
	p.reset()
	approveModified(t, ag, res.ApprovalIDs[0])
	if res, err = ag.ResumeRun(bossCtx, res.RunID); err != nil || res.Status != agentkit.RunCompleted {
		t.Fatalf("%v %+v", err, res)
	}
	p.wantAlice(t, "before_resume", "evaluate", "tool", "llm", "retriever", "skill_load", "can_use")
}

func TestInitiatorInContextOnSubAgentResume(t *testing.T) {
	p := &principalProbe{}
	child := probeAgent(t, p, "child", agentkit.ApprovalSync, lookups(), callRefund(), lookups(), agenttest.TextReply("完成"))
	parent := mustAgent(t, "parent",
		agentkit.WithLLM(agenttest.NewMockScriptedLLM(
			agenttest.ToolReply(agenttest.Call("s1", "child", map[string]string{"task": "退款"})),
			agenttest.TextReply("等待审批"), agenttest.TextReply("完成"))),
		agentkit.WithTools(agentkit.AsSubAgentTool(child, "退款助手")))
	res, err := parent.Run(bossCtx, agentkit.RunRequest{Input: "x", Principal: alice})
	if err != nil || res.Status != agentkit.RunWaiting {
		t.Fatalf("%v %+v", err, res)
	}
	p.wantAlice(t, "llm", "retriever", "skill_catalog", "skill_load", "can_use", "evaluate")
	p.reset()
	approveModified(t, parent, res.ApprovalIDs[0])
	if res, err = parent.ResumeRun(bossCtx, res.RunID); err != nil || res.Status != agentkit.RunCompleted {
		t.Fatalf("%v %+v", err, res)
	}
	p.wantAlice(t, "before_resume", "evaluate", "tool", "llm", "retriever", "skill_load", "can_use")
}

// Async 审批在 Decide 中直接执行工具，ctx 来自审批人的请求。
func TestInitiatorInContextOnAsyncDecide(t *testing.T) {
	p := &principalProbe{}
	ag := probeAgent(t, p, "a", agentkit.ApprovalAsync, callRefund(), agenttest.TextReply("已提交"))
	evs, err := collectEvents(t, ag.RunStream(bossCtx, agentkit.RunRequest{Input: "x", Principal: alice}))
	if err != nil {
		t.Fatal(err)
	}
	i := slices.IndexFunc(evs, func(ev agentkit.StreamEvent) bool { return ev.Type == agentkit.EventApprovalRequested })
	if i < 0 {
		t.Fatalf("no approval requested: %v", types(evs))
	}
	p.reset()
	approveModified(t, ag, evs[i].ApprovalID)
	p.wantAlice(t, "before_resume", "evaluate", "tool")
}

func TestInitiatorInContextForSummarizer(t *testing.T) {
	p := &principalProbe{}
	long := strings.Repeat("x", 400)
	ag := mustAgent(t, "a", agentkit.WithLLM(agenttest.NewMockScriptedLLM(agenttest.TextReply("完成"))),
		agentkit.WithContextConfig(agentkit.ContextConfig{
			ContextWindow: 1000, TriggerRatio: 0.6, TargetRatio: 0.5,
			BytesPerToken: 1, SafetyFactor: 1, KeepRecentTurns: 1,
			Summarizer: probeLLM{agenttest.NewMockScriptedLLM(agenttest.TextReply("摘要")), p, "summarizer"},
		}))
	history := []agentkit.Message{
		conversation.NewText(conversation.RoleUser, "一"), conversation.NewText(conversation.RoleAssistant, long),
		conversation.NewText(conversation.RoleUser, "二"), conversation.NewText(conversation.RoleAssistant, long),
	}
	if _, err := ag.Run(bossCtx, agentkit.RunRequest{Input: "三", History: history, Principal: alice}); err != nil {
		t.Fatal(err)
	}
	p.wantAlice(t, "summarizer")
}
