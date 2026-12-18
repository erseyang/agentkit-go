package agenttest

import (
	"context"
	"math"
	"testing"

	"go.qbxhub.com/agentkit-go/core/knowledge"
)

// VectorStoreContract 是所有 knowledge.VectorStore 实现都应通过的契约测试集
// （内存实现、pgvector、Qdrant 共用）。Store 必须是空的；Dim >= 4。
//
// 校验：字段与元数据完整往返、按余弦相似度降序、TopK、元数据过滤、MinScore、
// 同 ID 覆盖写入、按文档删除只影响指定文档。
type VectorStoreContract struct {
	Store knowledge.VectorStore
	Dim   int
}

// Run 执行契约测试。
func (c VectorStoreContract) Run(t *testing.T) {
	t.Helper()
	ctx := context.Background()
	dim := max(c.Dim, 4)
	axis := func(i int, w float32) []float32 { // 第 i 维为 1，并在第 3 维加一点扰动
		v := make([]float32, dim)
		v[i] = 1
		v[3] = w
		return v
	}
	chunks := []knowledge.Chunk{
		{ID: "refund#0", DocID: "refund", Index: 0, Title: "退款", Source: "kb/refund.md", Text: "签收后七天内可退款", Metadata: map[string]string{"tenant": "t1", "lang": "zh"}},
		{ID: "refund#1", DocID: "refund", Index: 1, Title: "退款", Source: "kb/refund.md", Text: "超过七天需审批", Metadata: map[string]string{"tenant": "t1", "lang": "zh"}},
		{ID: "invoice#0", DocID: "invoice", Index: 0, Title: "发票", Source: "kb/invoice.md", Text: "退款前红冲发票", Metadata: map[string]string{"tenant": "t1"}},
		{ID: "ship#0", DocID: "ship", Index: 0, Title: "物流", Source: "kb/ship.md", Text: "三天送达", Metadata: map[string]string{"tenant": "t2"}},
	}
	vectors := [][]float32{axis(0, 0), axis(0, 0.5), axis(1, 0.2), axis(0, 0.1)}
	if err := c.Store.Upsert(ctx, chunks, vectors); err != nil {
		t.Fatalf("contract: upsert: %v", err)
	}

	got, err := c.Store.Search(ctx, axis(0, 0), knowledge.Query{TopK: 3})
	if err != nil {
		t.Fatalf("contract: search: %v", err)
	}
	if len(got) != 3 {
		t.Fatalf("contract: TopK=3 returned %d", len(got))
	}
	want := []string{"refund#0", "ship#0", "refund#1"}
	for i, id := range want {
		if got[i].ID != id {
			t.Fatalf("contract: order %v, want %v", ids(got), want)
		}
	}
	if math.Abs(got[0].Score-1) > 1e-4 || got[1].Score <= got[2].Score {
		t.Fatalf("contract: scores must be cosine similarity in descending order: %v", scores(got))
	}
	r := got[0]
	if r.DocID != "refund" || r.Index != 0 || r.Title != "退款" || r.Source != "kb/refund.md" || r.Text != "签收后七天内可退款" ||
		r.Metadata["tenant"] != "t1" || r.Metadata["lang"] != "zh" {
		t.Fatalf("contract: fields did not round-trip: %+v", r)
	}

	got, _ = c.Store.Search(ctx, axis(0, 0), knowledge.Query{TopK: 10, Filter: map[string]string{"tenant": "t1", "lang": "zh"}})
	if len(got) != 2 || got[0].ID != "refund#0" || got[1].ID != "refund#1" {
		t.Fatalf("contract: filter returned %v", ids(got))
	}
	got, _ = c.Store.Search(ctx, axis(0, 0), knowledge.Query{TopK: 10, MinScore: 0.95})
	if len(got) != 2 || got[0].ID != "refund#0" || got[1].ID != "ship#0" {
		t.Fatalf("contract: MinScore returned %v %v", ids(got), scores(got))
	}

	// 同 ID 覆盖写入。
	updated := chunks[1]
	updated.Text = "超过七天需主管审批（新版）"
	if err := c.Store.Upsert(ctx, []knowledge.Chunk{updated}, [][]float32{axis(2, 0)}); err != nil {
		t.Fatalf("contract: upsert overwrite: %v", err)
	}
	got, _ = c.Store.Search(ctx, axis(2, 0), knowledge.Query{TopK: 1})
	if len(got) != 1 || got[0].ID != "refund#1" || got[0].Text != updated.Text {
		t.Fatalf("contract: overwrite returned %+v", got)
	}

	if err := c.Store.DeleteDocuments(ctx, "refund", "missing"); err != nil {
		t.Fatalf("contract: delete: %v", err)
	}
	got, _ = c.Store.Search(ctx, axis(0, 0), knowledge.Query{TopK: 10})
	if len(got) != 2 {
		t.Fatalf("contract: after delete %v", ids(got))
	}
	for _, g := range got {
		if g.DocID == "refund" {
			t.Fatal("contract: deleted document still returned")
		}
	}
	if err := c.Store.Upsert(ctx, chunks[:1], nil); err == nil {
		t.Error("contract: length mismatch must fail")
	}
}

func ids(cs []knowledge.Chunk) []string {
	out := make([]string, len(cs))
	for i, c := range cs {
		out[i] = c.ID
	}
	return out
}

func scores(cs []knowledge.Chunk) []float64 {
	out := make([]float64, len(cs))
	for i, c := range cs {
		out[i] = c.Score
	}
	return out
}
