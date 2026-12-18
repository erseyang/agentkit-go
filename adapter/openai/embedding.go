package openai

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"strings"
	"time"

	"go.qbxhub.com/agentkit-go/port"
)

// EmbedderConfig 是向量化客户端配置（OpenAI 兼容的 /embeddings 接口）。
//
// 例如 OpenAI text-embedding-3-small、百炼兼容模式 text-embedding-v4、
// Ollama（http://localhost:11434/v1）nomic-embed-text。
type EmbedderConfig struct {
	BaseURL string
	APIKey  string
	Model   string
	// Dimensions 可选：要求输出维度（需模型支持）。
	Dimensions int
	// BatchSize 是单次请求的最大条数，默认 10（百炼兼容模式的上限）。
	BatchSize  int
	Headers    map[string]string
	HTTPClient *http.Client
}

// Embedder 实现 port.Embedder。
type Embedder struct {
	cfg EmbedderConfig
}

var _ port.Embedder = (*Embedder)(nil)

// NewEmbedder 创建向量化客户端。
func NewEmbedder(cfg EmbedderConfig) (*Embedder, error) {
	if cfg.BaseURL == "" || cfg.Model == "" {
		return nil, errors.New("openai: BaseURL and Model are required")
	}
	cfg.BaseURL = strings.TrimRight(cfg.BaseURL, "/")
	if cfg.BatchSize <= 0 {
		cfg.BatchSize = 10
	}
	if cfg.HTTPClient == nil {
		cfg.HTTPClient = &http.Client{Timeout: 60 * time.Second}
	}
	return &Embedder{cfg: cfg}, nil
}

// Embed 实现 port.Embedder（OpenAI 兼容接口不区分文档与查询，kind 被忽略）。
func (e *Embedder) Embed(ctx context.Context, texts []string, _ port.EmbedKind) ([][]float32, error) {
	out := make([][]float32, 0, len(texts))
	for i := 0; i < len(texts); i += e.cfg.BatchSize {
		part := texts[i:min(i+e.cfg.BatchSize, len(texts))]
		vecs, err := e.embed(ctx, part)
		if err != nil {
			return nil, err
		}
		out = append(out, vecs...)
	}
	return out, nil
}

func (e *Embedder) embed(ctx context.Context, texts []string) ([][]float32, error) {
	body := map[string]any{"model": e.cfg.Model, "input": texts, "encoding_format": "float"}
	if e.cfg.Dimensions > 0 {
		body["dimensions"] = e.cfg.Dimensions
	}
	raw, _ := json.Marshal(body)
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, e.cfg.BaseURL+"/embeddings", bytes.NewReader(raw))
	if err != nil {
		return nil, fmt.Errorf("openai: %w", err)
	}
	req.Header.Set("Content-Type", "application/json")
	if e.cfg.APIKey != "" {
		req.Header.Set("Authorization", "Bearer "+e.cfg.APIKey)
	}
	for k, v := range e.cfg.Headers {
		req.Header.Set(k, v)
	}
	resp, err := e.cfg.HTTPClient.Do(req)
	if err != nil {
		return nil, fmt.Errorf("openai: %w", err)
	}
	defer resp.Body.Close()
	b, err := io.ReadAll(io.LimitReader(resp.Body, 64<<20))
	if err != nil {
		return nil, fmt.Errorf("openai: read response: %w", err)
	}
	if resp.StatusCode/100 != 2 {
		return nil, newAPIError(resp.StatusCode, b)
	}
	var out struct {
		Data []struct {
			Index     int       `json:"index"`
			Embedding []float32 `json:"embedding"`
		} `json:"data"`
	}
	if err := json.Unmarshal(b, &out); err != nil {
		return nil, fmt.Errorf("openai: decode embeddings: %w", err)
	}
	if len(out.Data) != len(texts) {
		return nil, fmt.Errorf("openai: got %d embeddings for %d inputs", len(out.Data), len(texts))
	}
	vecs := make([][]float32, len(texts))
	for _, d := range out.Data {
		if d.Index < 0 || d.Index >= len(vecs) || vecs[d.Index] != nil {
			return nil, fmt.Errorf("openai: invalid embedding index %d", d.Index)
		}
		vecs[d.Index] = d.Embedding
	}
	return vecs, nil
}
