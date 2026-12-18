package rag_test

import (
	"context"
	"strings"
	"testing"

	"go.qbxhub.com/agentkit-go/agenttest"
	"go.qbxhub.com/agentkit-go/app/rag"
	"go.qbxhub.com/agentkit-go/core/knowledge"
)

var docs = []knowledge.Document{
	{ID: "refund", Title: "退款政策", Source: "kb/refund.md", Text: "订单签收后七天内可以申请退款。超过七天的退款需要主管审批。", Metadata: map[string]string{"tenant": "t1"}},
	{ID: "invoice", Title: "发票规则", Source: "kb/invoice.md", Text: "电子发票在付款后当天开具。退款前需要先红冲原发票。", Metadata: map[string]string{"tenant": "t1"}},
	{ID: "ship", Title: "物流说明", Source: "kb/ship.md", Text: "包裹通常在三天内送达，偏远地区需要五到七天。", Metadata: map[string]string{"tenant": "t2"}},
}

func TestIndexAndRetrieve(t *testing.T) {
	ctx := context.Background()
	emb := &agenttest.HashEmbedder{}
	store := knowledge.NewMemoryVectorStore()
	ix := &rag.Indexer{Embedder: emb, Store: store, BatchSize: 2}
	n, err := ix.Index(ctx, docs...)
	if err != nil || n != 3 {
		t.Fatalf("%v %d", err, n)
	}
	r := &rag.VectorRetriever{Embedder: emb, Store: store}
	got, err := r.Retrieve(ctx, knowledge.Query{Text: "超过七天还能退款吗", TopK: 2})
	if err != nil || len(got) != 2 || got[0].DocID != "refund" {
		t.Fatalf("%v %+v", err, got)
	}
	got, _ = r.Retrieve(ctx, knowledge.Query{Text: "包裹多久送达", Filter: map[string]string{"tenant": "t1"}})
	for _, c := range got {
		if c.Metadata["tenant"] != "t1" {
			t.Fatalf("filter leaked %+v", c)
		}
	}
	// 重新入库替换旧片段。
	_, _ = ix.Index(ctx, knowledge.Document{ID: "refund", Text: "新政策：签收后十五天内可退款。", Metadata: map[string]string{"tenant": "t1"}})
	if store.Len() != 3 {
		t.Fatalf("re-index must replace chunks, len=%d", store.Len())
	}
	if empty, _ := r.Retrieve(ctx, knowledge.Query{Text: "  "}); empty != nil {
		t.Fatal("blank query")
	}

	out := rag.Render([]knowledge.Chunk{{DocID: "refund", Title: "退款政策", Source: "kb/refund.md", Text: strings.Repeat("长", 20), Score: 0.873}}, 10)
	if out != "[1] 来源：退款政策 · kb/refund.md（相关度 0.87）\n"+strings.Repeat("长", 10)+"…\n" {
		t.Fatalf("%q", out)
	}
}
