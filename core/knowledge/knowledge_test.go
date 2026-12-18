package knowledge

import (
	"context"
	"errors"
	"strings"
	"testing"
	"unicode/utf8"
)

func TestSplitterRespectsBoundariesAndSize(t *testing.T) {
	text := "退款政策。订单签收后七天内可申请退款！超过七天需要主管审批？\n\n" +
		strings.Repeat("这是一段很长的说明文字，", 30) + "\n\n" +
		"Refunds are processed within 3 days. Contact support for help."
	chunks, err := Splitter{Size: 60, Overlap: 10}.Split(Document{ID: "d1", Source: "kb/refund.md", Text: text, Metadata: map[string]string{"tenant": "t1"}})
	if err != nil {
		t.Fatal(err)
	}
	if len(chunks) < 4 {
		t.Fatalf("chunks = %d", len(chunks))
	}
	for i, c := range chunks {
		if n := utf8.RuneCountInString(c.Text); n > 60 || n == 0 {
			t.Errorf("chunk %d has %d runes", i, n)
		}
		if c.ID != "d1#"+string(rune('0'+i)) && i < 10 {
			t.Errorf("chunk id %s", c.ID)
		}
		if c.DocID != "d1" || c.Source != "kb/refund.md" || c.Metadata["tenant"] != "t1" || c.Index != i {
			t.Errorf("chunk %d fields: %+v", i, c)
		}
	}
	if !strings.HasPrefix(chunks[0].Text, "退款政策。订单签收后七天内可申请退款！") {
		t.Errorf("first chunk should start at a sentence boundary: %q", chunks[0].Text)
	}
	// 长段落被硬切时相邻片段有重叠。
	if a, b := []rune(chunks[1].Text), []rune(chunks[2].Text); string(a[len(a)-10:]) != string(b[:10]) {
		t.Errorf("expected 10-rune overlap between %q and %q", chunks[1].Text, chunks[2].Text)
	}
	chunks[0].Metadata["tenant"] = "x"
	if chunks[1].Metadata["tenant"] != "t1" {
		t.Error("metadata must be copied per chunk")
	}
	if _, err := (Splitter{}).Split(Document{ID: "x", Text: "  "}); !errors.Is(err, ErrInvalidDocument) {
		t.Fatal(err)
	}
	// 短文档合并为一个片段。
	short, _ := Splitter{}.Split(Document{ID: "s", Text: "第一段。\n\n第二段。"})
	if len(short) != 1 || short[0].Text != "第一段。\n第二段。" {
		t.Fatalf("short = %+v", short)
	}
}

func TestMemoryVectorStore(t *testing.T) {
	ctx := context.Background()
	s := NewMemoryVectorStore()
	chunks := []Chunk{
		{ID: "a#0", DocID: "a", Text: "退款", Metadata: map[string]string{"tenant": "t1"}},
		{ID: "a#1", DocID: "a", Text: "发票", Metadata: map[string]string{"tenant": "t1"}},
		{ID: "b#0", DocID: "b", Text: "物流", Metadata: map[string]string{"tenant": "t2"}},
	}
	vecs := [][]float32{{1, 0, 0}, {0, 1, 0}, {0.9, 0.1, 0}}
	if err := s.Upsert(ctx, chunks, vecs); err != nil {
		t.Fatal(err)
	}
	got, _ := s.Search(ctx, []float32{1, 0.05, 0}, Query{TopK: 2})
	if len(got) != 2 || got[0].ID != "a#0" || got[1].ID != "b#0" || got[0].Score < 0.99 {
		t.Fatalf("got = %+v", got)
	}
	got, _ = s.Search(ctx, []float32{1, 0.05, 0}, Query{Filter: map[string]string{"tenant": "t1"}, MinScore: 0.5})
	if len(got) != 1 || got[0].ID != "a#0" {
		t.Fatalf("filtered = %+v", got)
	}
	_ = s.DeleteDocuments(ctx, "a")
	if s.Len() != 1 {
		t.Fatalf("len = %d", s.Len())
	}
	if err := s.Upsert(ctx, chunks, vecs[:1]); err == nil {
		t.Fatal("length mismatch")
	}
	if Cosine([]float32{0, 0}, []float32{1, 0}, 0, 0) != 0 {
		t.Fatal("zero vector")
	}
}
