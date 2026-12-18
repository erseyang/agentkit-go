package port

import "context"

// EmbedKind 区分文档与查询（部分模型对二者使用不同的编码方式）。
type EmbedKind string

const (
	EmbedDocument EmbedKind = "document"
	EmbedQuery    EmbedKind = "query"
)

// Embedder 是文本向量化端口。返回的向量与输入一一对应、维度一致。实现必须并发安全。
type Embedder interface {
	Embed(ctx context.Context, texts []string, kind EmbedKind) ([][]float32, error)
}
