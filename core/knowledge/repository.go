package knowledge

import "context"

// Retriever 按查询返回相关片段（按 Score 降序）。可以是向量检索、关键词检索或二者混合，
// 也可以直接对接托管的知识库服务。实现必须并发安全。
type Retriever interface {
	Retrieve(ctx context.Context, q Query) ([]Chunk, error)
}

// VectorStore 是片段向量的存储。实现必须并发安全。
type VectorStore interface {
	// Upsert 写入片段及其向量（按片段 ID 覆盖）。len(chunks) == len(vectors)。
	Upsert(ctx context.Context, chunks []Chunk, vectors [][]float32) error
	// Search 返回与 vector 最相似的片段，遵守 q.TopK、q.Filter 与 q.MinScore（余弦相似度）。
	Search(ctx context.Context, vector []float32, q Query) ([]Chunk, error)
	// DeleteDocuments 删除这些文档的全部片段。
	DeleteDocuments(ctx context.Context, docIDs ...string) error
}
