// Package rag 实现检索增强生成的应用用例：向量检索器、文档入库与检索结果渲染。
//
// 检索结果在交给模型时统一包装为带编号与来源的资料块，并标注为外部数据
// （防间接 Prompt 注入）；模型引用时使用 [编号]。
package rag

import (
	"context"
	"errors"
	"fmt"
	"strings"

	"go.qbxhub.com/agentkit-go/core/knowledge"
	"go.qbxhub.com/agentkit-go/core/run"
	"go.qbxhub.com/agentkit-go/port"
)

// VectorRetriever 用 Embedder 向量化查询，再在 VectorStore 中检索。
type VectorRetriever struct {
	Embedder port.Embedder
	Store    knowledge.VectorStore
}

var _ knowledge.Retriever = (*VectorRetriever)(nil)

// Retrieve 实现 knowledge.Retriever。
func (r *VectorRetriever) Retrieve(ctx context.Context, q knowledge.Query) ([]knowledge.Chunk, error) {
	if strings.TrimSpace(q.Text) == "" {
		return nil, nil
	}
	vecs, err := r.Embedder.Embed(ctx, []string{q.Text}, port.EmbedQuery)
	if err != nil {
		return nil, fmt.Errorf("rag: embed query: %w", err)
	}
	if len(vecs) != 1 {
		return nil, errors.New("rag: embedder returned no vector")
	}
	return r.Store.Search(ctx, vecs[0], q.Normalize())
}

// Indexer 把文档切分、向量化后写入 VectorStore。
type Indexer struct {
	Embedder port.Embedder
	Store    knowledge.VectorStore
	Splitter knowledge.Splitter
	// BatchSize 是单次向量化的片段数，默认 16（多数服务对单次条数有上限）。
	BatchSize int
}

// Index 入库文档：先删除同 ID 文档的旧片段，再写入新片段，返回写入的片段数。
// 删除与写入不是原子的；需要强一致时请在存储层使用事务或版本化文档 ID。
func (ix *Indexer) Index(ctx context.Context, docs ...knowledge.Document) (int, error) {
	batch := ix.BatchSize
	if batch <= 0 {
		batch = 16
	}
	total := 0
	for _, doc := range docs {
		chunks, err := ix.Splitter.Split(doc)
		if err != nil {
			return total, err
		}
		vecs := make([][]float32, 0, len(chunks))
		for i := 0; i < len(chunks); i += batch {
			part := chunks[i:min(i+batch, len(chunks))]
			texts := make([]string, len(part))
			for j, c := range part {
				texts[j] = embedText(c)
			}
			v, err := ix.Embedder.Embed(ctx, texts, port.EmbedDocument)
			if err != nil {
				return total, fmt.Errorf("rag: embed %s: %w", doc.ID, err)
			}
			if len(v) != len(part) {
				return total, fmt.Errorf("rag: embedder returned %d vectors for %d texts", len(v), len(part))
			}
			vecs = append(vecs, v...)
		}
		if err := ix.Store.DeleteDocuments(ctx, doc.ID); err != nil {
			return total, fmt.Errorf("rag: delete %s: %w", doc.ID, err)
		}
		if err := ix.Store.Upsert(ctx, chunks, vecs); err != nil {
			return total, fmt.Errorf("rag: upsert %s: %w", doc.ID, err)
		}
		total += len(chunks)
	}
	return total, nil
}

// embedText 向量化时带上标题，提升短片段的召回。
func embedText(c knowledge.Chunk) string {
	if c.Title == "" {
		return c.Text
	}
	return c.Title + "\n" + c.Text
}

// Render 把检索结果渲染为交给模型的资料块（编号从 1 开始，单片最多 maxChars 个字符）。
func Render(chunks []knowledge.Chunk, maxChars int) string {
	return render(chunks, func(i int) int { return i + 1 }, maxChars)
}

// RenderRefs 同 Render，但使用 refs 中已分配的编号。refs 与 chunks 一一对应。
func RenderRefs(chunks []knowledge.Chunk, refs []run.RetrievedRef, maxChars int) string {
	return render(chunks, func(i int) int { return refs[i].Index }, maxChars)
}

func render(chunks []knowledge.Chunk, index func(int) int, maxChars int) string {
	var b strings.Builder
	for i, c := range chunks {
		src := c.Source
		if src == "" {
			src = c.DocID
		}
		if c.Title != "" {
			src = c.Title + " · " + src
		}
		fmt.Fprintf(&b, "[%d] 来源：%s（相关度 %.2f）\n%s\n", index(i), src, c.Score, truncate(c.Text, maxChars))
		if i < len(chunks)-1 {
			b.WriteString("\n")
		}
	}
	return b.String()
}

func truncate(s string, max int) string {
	r := []rune(s)
	if max <= 0 || len(r) <= max {
		return s
	}
	return string(r[:max]) + "…"
}
