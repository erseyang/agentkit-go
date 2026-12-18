// Package qdrant 是基于 Qdrant 的 knowledge.VectorStore，直接调用 REST API（只依赖标准库）。
//
//	store, _ := qdrant.New(qdrant.Config{URL: "http://localhost:6333", Collection: "kb", Dimensions: 1024})
//	_ = store.EnsureCollection(ctx) // 不存在时创建集合（余弦距离）与 doc_id 索引
//	retriever := &agentkit.VectorRetriever{Embedder: emb, Store: store}
//
// 片段 ID 映射为确定性的 UUID 作为点 ID（Qdrant 只接受整数或 UUID），原 ID 存在 payload 中。
// 元数据存在 payload.metadata 下，过滤条件转为 must + match。检索使用 Query API（Qdrant 1.10+）。
package qdrant

import (
	"bytes"
	"context"
	"crypto/sha1"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"strings"
	"time"

	"go.qbxhub.com/agentkit-go/core/knowledge"
)

// Config 是存储配置。
type Config struct {
	// URL 默认 http://localhost:6333。
	URL        string
	APIKey     string // Qdrant Cloud 或开启鉴权时使用（api-key 头）
	Collection string
	// Dimensions 是向量维度，EnsureCollection 建集合时使用。
	Dimensions int
	// NoWait 为 true 时写入与删除不等待索引完成（吞吐更高，但随后可能暂时检索不到）。
	NoWait     bool
	HTTPClient *http.Client
}

// Store 实现 knowledge.VectorStore。
type Store struct {
	cfg Config
}

var _ knowledge.VectorStore = (*Store)(nil)

// New 创建存储。
func New(cfg Config) (*Store, error) {
	if cfg.Collection == "" {
		return nil, errors.New("qdrant: Collection is required")
	}
	if cfg.URL == "" {
		cfg.URL = "http://localhost:6333"
	}
	cfg.URL = strings.TrimRight(cfg.URL, "/")
	if cfg.HTTPClient == nil {
		cfg.HTTPClient = &http.Client{Timeout: 30 * time.Second}
	}
	return &Store{cfg: cfg}, nil
}

// APIError 是 Qdrant 返回的错误。
type APIError struct {
	StatusCode int
	Message    string
}

func (e *APIError) Error() string { return fmt.Sprintf("qdrant: http %d: %s", e.StatusCode, e.Message) }

func (s *Store) path(p string) string {
	return s.cfg.URL + "/collections/" + url.PathEscape(s.cfg.Collection) + p
}

func (s *Store) wait() string {
	if s.cfg.NoWait {
		return "?wait=false"
	}
	return "?wait=true"
}

func (s *Store) do(ctx context.Context, method, u string, in, out any) error {
	var body io.Reader
	if in != nil {
		b, err := json.Marshal(in)
		if err != nil {
			return err
		}
		body = bytes.NewReader(b)
	}
	req, err := http.NewRequestWithContext(ctx, method, u, body)
	if err != nil {
		return err
	}
	if in != nil {
		req.Header.Set("Content-Type", "application/json")
	}
	if s.cfg.APIKey != "" {
		req.Header.Set("api-key", s.cfg.APIKey)
	}
	resp, err := s.cfg.HTTPClient.Do(req)
	if err != nil {
		return fmt.Errorf("qdrant: %w", err)
	}
	defer resp.Body.Close()
	raw, err := io.ReadAll(io.LimitReader(resp.Body, 64<<20))
	if err != nil {
		return fmt.Errorf("qdrant: read response: %w", err)
	}
	if resp.StatusCode/100 != 2 {
		var e struct {
			Status struct {
				Error string `json:"error"`
			} `json:"status"`
		}
		msg := strings.TrimSpace(string(raw[:min(len(raw), 512)]))
		if json.Unmarshal(raw, &e) == nil && e.Status.Error != "" {
			msg = e.Status.Error
		}
		return &APIError{StatusCode: resp.StatusCode, Message: msg}
	}
	if out != nil {
		if err := json.Unmarshal(raw, out); err != nil {
			return fmt.Errorf("qdrant: decode response: %w", err)
		}
	}
	return nil
}

// EnsureCollection 在集合不存在时创建（余弦距离），并为 doc_id 建立 keyword 索引。
func (s *Store) EnsureCollection(ctx context.Context) error {
	err := s.do(ctx, http.MethodGet, s.path(""), nil, nil)
	var api *APIError
	switch {
	case err == nil:
		return nil
	case !errors.As(err, &api) || api.StatusCode != http.StatusNotFound:
		return err
	}
	if s.cfg.Dimensions <= 0 {
		return errors.New("qdrant: Dimensions is required to create the collection")
	}
	create := map[string]any{"vectors": map[string]any{"size": s.cfg.Dimensions, "distance": "Cosine"}}
	if err := s.do(ctx, http.MethodPut, s.path(""), create, nil); err != nil {
		return err
	}
	index := map[string]any{"field_name": "doc_id", "field_schema": "keyword"}
	return s.do(ctx, http.MethodPut, s.path("/index")+s.wait(), index, nil)
}

// CreateMetadataIndex 为常用的过滤字段（如 tenant）建立 keyword 索引，提升过滤检索性能。
func (s *Store) CreateMetadataIndex(ctx context.Context, keys ...string) error {
	for _, k := range keys {
		index := map[string]any{"field_name": "metadata." + k, "field_schema": "keyword"}
		if err := s.do(ctx, http.MethodPut, s.path("/index")+s.wait(), index, nil); err != nil {
			return err
		}
	}
	return nil
}

type payload struct {
	ChunkID  string            `json:"chunk_id"`
	DocID    string            `json:"doc_id"`
	Index    int               `json:"index"`
	Title    string            `json:"title,omitempty"`
	Source   string            `json:"source,omitempty"`
	Text     string            `json:"text"`
	Metadata map[string]string `json:"metadata,omitempty"`
}

type point struct {
	ID      string    `json:"id"`
	Vector  []float32 `json:"vector"`
	Payload payload   `json:"payload"`
}

// PointID 把片段 ID 映射为确定性的 UUID（SHA-1 名字空间形式，version 5）。
func PointID(chunkID string) string {
	h := sha1.Sum([]byte("agentkit:" + chunkID))
	h[6] = h[6]&0x0f | 0x50
	h[8] = h[8]&0x3f | 0x80
	return fmt.Sprintf("%x-%x-%x-%x-%x", h[0:4], h[4:6], h[6:8], h[8:10], h[10:16])
}

// Upsert 实现 knowledge.VectorStore（单次请求批量写入）。
func (s *Store) Upsert(ctx context.Context, chunks []knowledge.Chunk, vectors [][]float32) error {
	if len(chunks) != len(vectors) {
		return errors.New("qdrant: chunks and vectors length mismatch")
	}
	if len(chunks) == 0 {
		return nil
	}
	points := make([]point, len(chunks))
	for i, c := range chunks {
		points[i] = point{ID: PointID(c.ID), Vector: vectors[i], Payload: payload{
			ChunkID: c.ID, DocID: c.DocID, Index: c.Index, Title: c.Title, Source: c.Source, Text: c.Text, Metadata: c.Metadata,
		}}
	}
	return s.do(ctx, http.MethodPut, s.path("/points")+s.wait(), map[string]any{"points": points}, nil)
}

func filter(q knowledge.Query) map[string]any {
	if len(q.Filter) == 0 {
		return nil
	}
	var must []map[string]any
	for k, v := range q.Filter {
		must = append(must, map[string]any{"key": "metadata." + k, "match": map[string]any{"value": v}})
	}
	return map[string]any{"must": must}
}

// Search 实现 knowledge.VectorStore（余弦相似度，越大越相关）。
func (s *Store) Search(ctx context.Context, vector []float32, q knowledge.Query) ([]knowledge.Chunk, error) {
	q = q.Normalize()
	body := map[string]any{"query": vector, "limit": q.TopK, "with_payload": true}
	if f := filter(q); f != nil {
		body["filter"] = f
	}
	if q.MinScore != 0 {
		body["score_threshold"] = q.MinScore
	}
	var out struct {
		Result struct {
			Points []struct {
				Score   float64 `json:"score"`
				Payload payload `json:"payload"`
			} `json:"points"`
		} `json:"result"`
	}
	if err := s.do(ctx, http.MethodPost, s.path("/points/query"), body, &out); err != nil {
		return nil, err
	}
	chunks := make([]knowledge.Chunk, 0, len(out.Result.Points))
	for _, p := range out.Result.Points {
		pl := p.Payload
		chunks = append(chunks, knowledge.Chunk{
			ID: pl.ChunkID, DocID: pl.DocID, Index: pl.Index, Title: pl.Title, Source: pl.Source,
			Text: pl.Text, Metadata: pl.Metadata, Score: p.Score,
		})
	}
	return chunks, nil
}

// DeleteDocuments 实现 knowledge.VectorStore。
func (s *Store) DeleteDocuments(ctx context.Context, docIDs ...string) error {
	if len(docIDs) == 0 {
		return nil
	}
	body := map[string]any{"filter": map[string]any{"must": []map[string]any{
		{"key": "doc_id", "match": map[string]any{"any": docIDs}},
	}}}
	return s.do(ctx, http.MethodPost, s.path("/points/delete")+s.wait(), body, nil)
}
