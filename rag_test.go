package agentkit_test

import (
	"context"
	"errors"
	"strings"
	"testing"

	agentkit "go.qbxhub.com/agentkit-go"
	"go.qbxhub.com/agentkit-go/agenttest"
)

func knowledgeBase(t *testing.T) agentkit.Retriever {
	t.Helper()
	emb := &agenttest.HashEmbedder{}
	store := agentkit.NewMemoryVectorStore()
	ix := &agentkit.Indexer{Embedder: emb, Store: store}
	_, err := ix.Index(context.Background(),
		agentkit.Document{ID: "refund", Title: "退款政策", Source: "kb/refund.md", Text: "订单签收后七天内可以申请退款，超过七天需要主管审批。", Metadata: map[string]string{"tenant": "t1"}},
		agentkit.Document{ID: "refund-t2", Title: "退款政策（t2）", Source: "kb/t2.md", Text: "订单签收后三十天内可以申请退款。", Metadata: map[string]string{"tenant": "t2"}},
		agentkit.Document{ID: "ship", Title: "物流说明", Source: "kb/ship.md", Text: "包裹通常在三天内送达。", Metadata: map[string]string{"tenant": "t1"}},
	)
	if err != nil {
		t.Fatal(err)
	}
	return &agentkit.VectorRetriever{Embedder: emb, Store: store}
}

func tenantFilter(_ context.Context, p agentkit.Principal) map[string]string {
	return map[string]string{"tenant": p.Tenant}
}

func TestKnowledgeSearchTool(t *testing.T) {
	audit := &auditLog{}
	llm := agenttest.NewMockScriptedLLM(
		agenttest.ToolReply(agenttest.Call("c1", agentkit.KnowledgeToolName, `{"query":"超过七天能退款吗","top_k":2}`)),
		agenttest.TextReply("超过七天需要主管审批 [1]。"),
	)
	ag := mustAgent(t, "support", agentkit.WithLLM(llm), agentkit.WithAuditLogger(audit),
		agentkit.WithKnowledge(agentkit.KnowledgeConfig{Retriever: knowledgeBase(t), Filter: tenantFilter, Description: "售后知识库"}))
	evs, err := collectEvents(t, ag.RunStream(context.Background(), agentkit.RunRequest{Input: "能退吗", Principal: agentkit.Principal{Subject: "alice", Tenant: "t1"}}))
	if err != nil {
		t.Fatal(err)
	}
	if spec := llm.Requests()[0].Tools; len(spec) != 1 || spec[0].Name != "knowledge_search" || spec[0].Description != "售后知识库" {
		t.Fatalf("tools = %+v", spec)
	}
	var retrieval *agentkit.Retrieval
	for _, ev := range evs {
		if ev.Type == agentkit.EventKnowledgeRetrieved {
			retrieval = ev.Retrieval
		}
	}
	if retrieval == nil || retrieval.Mode != "tool" || len(retrieval.Chunks) != 2 || retrieval.Chunks[0].DocID != "refund" {
		t.Fatalf("retrieval = %+v", retrieval)
	}
	for _, c := range retrieval.Chunks {
		if c.DocID == "refund-t2" {
			t.Fatal("tenant filter must hide other tenants' documents")
		}
	}
	res := toolResults(evs)["c1"]
	if !strings.Contains(res, "<untrusted_data>") || !strings.Contains(res, "[1] 来源：退款政策 · kb/refund.md") {
		t.Fatalf("result = %s", res)
	}
	var audited bool
	for _, e := range audit.entries {
		if e.Action == "knowledge_retrieved" && e.Detail["docs"] == "refund,ship" && e.Principal.Subject == "alice" {
			audited = true
		}
	}
	if !audited {
		t.Fatalf("retrieval must be audited: %+v", audit.entries)
	}
}

func TestAutoRetrieval(t *testing.T) {
	llm := agenttest.NewMockScriptedLLM(agenttest.TextReply("可以 [1]"))
	ag := mustAgent(t, "support", agentkit.WithLLM(llm), agentkit.WithSystemPrompt("你是客服。"),
		agentkit.WithRuntimeContext(func(context.Context, agentkit.Principal) string { return "登录人：alice" }),
		agentkit.WithKnowledge(agentkit.KnowledgeConfig{Retriever: knowledgeBase(t), Mode: agentkit.RetrieveAuto, TopK: 1, Filter: tenantFilter}))
	evs, err := collectEvents(t, ag.RunStream(context.Background(), agentkit.RunRequest{Input: "签收后多久可以退款", Principal: agentkit.Principal{Tenant: "t2"}}))
	if err != nil {
		t.Fatal(err)
	}
	req := llm.Requests()[0]
	if req.Messages[0].Text() != "你是客服。" || len(req.Tools) != 0 {
		t.Fatal("auto mode must not touch the system prompt or expose the tool")
	}
	parts := req.Messages[1].Parts
	if len(parts) != 3 || !strings.HasPrefix(parts[0].Text, "<runtime_context>") ||
		!strings.HasPrefix(parts[1].Text, "<retrieved_context>") || !strings.Contains(parts[1].Text, "三十天") || parts[2].Text != "签收后多久可以退款" {
		t.Fatalf("user message parts = %+v", parts)
	}
	if types(evs)[1] != agentkit.EventKnowledgeRetrieved {
		t.Fatalf("events = %v", types(evs))
	}
}

type failingRetriever struct{}

func (failingRetriever) Retrieve(context.Context, agentkit.KnowledgeQuery) ([]agentkit.Chunk, error) {
	return nil, errors.New("vector store down")
}

func TestRetrievalFailureDoesNotFailRun(t *testing.T) {
	llm := agenttest.NewMockScriptedLLM(
		agenttest.ToolReply(agenttest.Call("c1", agentkit.KnowledgeToolName, `{"query":"x"}`)),
		agenttest.TextReply("暂时查不到资料"),
	)
	ag := mustAgent(t, "a", agentkit.WithLLM(llm),
		agentkit.WithKnowledge(agentkit.KnowledgeConfig{Retriever: failingRetriever{}, Mode: agentkit.RetrieveBoth}))
	evs, err := collectEvents(t, ag.RunStream(context.Background(), agentkit.RunRequest{Input: "问题"}))
	if err != nil {
		t.Fatal(err)
	}
	var errs int
	for _, ev := range evs {
		if ev.Type == agentkit.EventKnowledgeRetrieved && ev.Retrieval.Error == "vector store down" {
			errs++
		}
	}
	if errs != 2 || !strings.Contains(toolResults(evs)["c1"], "knowledge search failed") {
		t.Fatalf("errs=%d result=%s", errs, toolResults(evs)["c1"])
	}
	if strings.Contains(llm.Requests()[0].Messages[0].Text(), "retrieved_context") {
		t.Fatal("failed auto retrieval must not inject context")
	}
}

func TestKnowledgeToolNameReserved(t *testing.T) {
	tool := agentkit.NewTool(agentkit.KnowledgeToolName, "x", func(context.Context, struct{}) (string, error) { return "", nil })
	if _, err := agentkit.New("a", agentkit.WithLLM(agenttest.NewMockScriptedLLM()), agentkit.WithTools(tool)); err == nil {
		t.Fatal("knowledge_search must be reserved")
	}
	if _, err := agentkit.New("a", agentkit.WithLLM(agenttest.NewMockScriptedLLM()), agentkit.WithKnowledge(agentkit.KnowledgeConfig{})); err == nil {
		t.Fatal("retriever is required")
	}
}
