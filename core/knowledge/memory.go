package knowledge

import (
	"context"
	"errors"
	"math"
	"slices"
	"sync"
)

// MemoryVectorStore 是暴力余弦检索的内存实现，适合单测、示例与几千条以内的小型知识库。
type MemoryVectorStore struct {
	mu    sync.RWMutex
	items map[string]memoryItem
}

type memoryItem struct {
	chunk  Chunk
	vector []float32
	norm   float64
}

var _ VectorStore = (*MemoryVectorStore)(nil)

// NewMemoryVectorStore 创建内存向量存储。
func NewMemoryVectorStore() *MemoryVectorStore {
	return &MemoryVectorStore{items: map[string]memoryItem{}}
}

// Upsert 实现 VectorStore。
func (m *MemoryVectorStore) Upsert(_ context.Context, chunks []Chunk, vectors [][]float32) error {
	if len(chunks) != len(vectors) {
		return errors.New("knowledge: chunks and vectors length mismatch")
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	for i, c := range chunks {
		c.Score = 0
		c.Metadata = cloneMeta(c.Metadata)
		v := slices.Clone(vectors[i])
		m.items[c.ID] = memoryItem{chunk: c, vector: v, norm: norm(v)}
	}
	return nil
}

// Search 实现 VectorStore。
func (m *MemoryVectorStore) Search(_ context.Context, vector []float32, q Query) ([]Chunk, error) {
	q = q.Normalize()
	qn := norm(vector)
	m.mu.RLock()
	defer m.mu.RUnlock()
	var out []Chunk
	for _, it := range m.items {
		if !q.Matches(it.chunk.Metadata) || len(it.vector) != len(vector) {
			continue
		}
		score := Cosine(vector, it.vector, qn, it.norm)
		if q.MinScore != 0 && score < q.MinScore {
			continue
		}
		c := it.chunk
		c.Metadata = cloneMeta(c.Metadata)
		c.Score = score
		out = append(out, c)
	}
	slices.SortFunc(out, func(a, b Chunk) int {
		switch {
		case a.Score > b.Score:
			return -1
		case a.Score < b.Score:
			return 1
		}
		if a.ID < b.ID {
			return -1
		}
		return 1
	})
	return out[:min(len(out), q.TopK)], nil
}

// DeleteDocuments 实现 VectorStore。
func (m *MemoryVectorStore) DeleteDocuments(_ context.Context, docIDs ...string) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	for id, it := range m.items {
		if slices.Contains(docIDs, it.chunk.DocID) {
			delete(m.items, id)
		}
	}
	return nil
}

// Len 返回片段数。
func (m *MemoryVectorStore) Len() int {
	m.mu.RLock()
	defer m.mu.RUnlock()
	return len(m.items)
}

func norm(v []float32) float64 {
	s := 0.0
	for _, x := range v {
		s += float64(x) * float64(x)
	}
	return math.Sqrt(s)
}

// Cosine 计算余弦相似度；na、nb 是预先算好的模长（传 0 时现算）。
func Cosine(a, b []float32, na, nb float64) float64 {
	if na == 0 {
		na = norm(a)
	}
	if nb == 0 {
		nb = norm(b)
	}
	if na == 0 || nb == 0 || len(a) != len(b) {
		return 0
	}
	dot := 0.0
	for i := range a {
		dot += float64(a[i]) * float64(b[i])
	}
	return dot / (na * nb)
}
