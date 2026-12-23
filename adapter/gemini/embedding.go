package gemini

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"net/http"
	"strings"
	"time"

	"go.qbxhub.com/agentkit-go/adapter/internal/llmhttp"
	"go.qbxhub.com/agentkit-go/port"
)

// EmbedderConfig 是向量化客户端配置（batchEmbedContents 接口）。
type EmbedderConfig struct {
	// BaseURL 默认 https://generativelanguage.googleapis.com/v1beta（含版本号）。
	BaseURL string
	APIKey  string
	Model   string // 如 gemini-embedding-2、gemini-embedding-001
	// Dimensions 可选：输出维度。不同维度、不同模型的向量不能混用。
	Dimensions int
	// BatchSize 是单次请求的最大条数，默认 100。
	BatchSize  int
	Headers    map[string]string
	HTTPClient *http.Client
	// Task 决定如何区分文档与查询，为空时按模型名选择。
	Task TaskStyle
}

// TaskStyle 是区分文档与查询的方式。
type TaskStyle string

const (
	// TaskType 使用 taskType 字段（RETRIEVAL_DOCUMENT / RETRIEVAL_QUERY），适用于 gemini-embedding-001。
	TaskType TaskStyle = "type"
	// TaskPrefix 使用官方约定的文本前缀，适用于 gemini-embedding-2（不支持 taskType）。
	TaskPrefix TaskStyle = "prefix"
	// TaskNone 不区分，原样发送文本。
	TaskNone TaskStyle = "none"
)

// nativeDimensions 是模型的完整输出维度，该维度的向量已归一化。
const nativeDimensions = 3072

// Embedder 实现 port.Embedder。
type Embedder struct {
	cfg EmbedderConfig
}

var _ port.Embedder = (*Embedder)(nil)

// NewEmbedder 创建向量化客户端。
func NewEmbedder(cfg EmbedderConfig) (*Embedder, error) {
	cfg.Model = modelID(cfg.Model)
	if cfg.Model == "" {
		return nil, errors.New("gemini: Model is required")
	}
	if cfg.BaseURL == "" {
		cfg.BaseURL = defaultBaseURL
	}
	cfg.BaseURL = strings.TrimRight(cfg.BaseURL, "/")
	if cfg.BatchSize <= 0 {
		cfg.BatchSize = 100
	}
	if cfg.HTTPClient == nil {
		cfg.HTTPClient = &http.Client{Timeout: 60 * time.Second}
	}
	switch cfg.Task {
	case "":
		cfg.Task = TaskPrefix
		if cfg.Model == "gemini-embedding-001" {
			cfg.Task = TaskType
		}
	case TaskType, TaskPrefix, TaskNone:
	default:
		return nil, fmt.Errorf("gemini: unknown Task %q", cfg.Task)
	}
	return &Embedder{cfg: cfg}, nil
}

type wireEmbedRequest struct {
	Model   string           `json:"model"`
	Content wireContent      `json:"content"`
	Config  *wireEmbedConfig `json:"embedContentConfig,omitempty"`
}

type wireEmbedConfig struct {
	TaskType   string `json:"taskType,omitempty"`
	Dimensions int    `json:"outputDimensionality,omitempty"`
}

// Embed 实现 port.Embedder。kind 为空时不附加任务信息。失败时返回 *port.ProviderError。
func (e *Embedder) Embed(ctx context.Context, texts []string, kind port.EmbedKind) ([][]float32, error) {
	out := make([][]float32, 0, len(texts))
	for i := 0; i < len(texts); i += e.cfg.BatchSize {
		vecs, err := e.embed(ctx, texts[i:min(i+e.cfg.BatchSize, len(texts))], kind)
		if err != nil {
			return nil, err
		}
		out = append(out, vecs...)
	}
	return out, nil
}

func (e *Embedder) embed(ctx context.Context, texts []string, kind port.EmbedKind) ([][]float32, error) {
	ec := wireEmbedConfig{Dimensions: e.cfg.Dimensions}
	if e.cfg.Task == TaskType {
		switch kind {
		case port.EmbedDocument:
			ec.TaskType = "RETRIEVAL_DOCUMENT"
		case port.EmbedQuery:
			ec.TaskType = "RETRIEVAL_QUERY"
		}
	}
	var in struct {
		Requests []wireEmbedRequest `json:"requests"`
	}
	for _, t := range texts {
		if e.cfg.Task == TaskPrefix {
			switch kind {
			case port.EmbedDocument:
				t = "title: none | text: " + t
			case port.EmbedQuery:
				t = "task: search result | query: " + t
			}
		}
		r := wireEmbedRequest{Model: "models/" + e.cfg.Model, Content: wireContent{Parts: []wirePart{{Text: &t}}}}
		if ec != (wireEmbedConfig{}) {
			r.Config = &ec
		}
		in.Requests = append(in.Requests, r)
	}
	body, err := json.Marshal(in)
	if err != nil {
		return nil, llmhttp.BadRequest(provider, err)
	}
	var res struct {
		Embeddings []struct {
			Values []float32 `json:"values"`
		} `json:"embeddings"`
	}
	ep := llmhttp.Endpoint{Provider: provider, Client: e.cfg.HTTPClient, ParseError: parseError}
	if err := ep.PostJSON(ctx, modelURL(e.cfg.BaseURL, e.cfg.Model, "batchEmbedContents"), body, &res,
		authHeader(e.cfg.APIKey), e.cfg.Headers); err != nil {
		return nil, err
	}
	if len(res.Embeddings) != len(texts) {
		return nil, llmhttp.Malformed(provider, fmt.Errorf("got %d embeddings for %d inputs", len(res.Embeddings), len(texts)))
	}
	out := make([][]float32, len(texts))
	for i, em := range res.Embeddings {
		if n := len(em.Values); n == 0 || e.cfg.Dimensions > 0 && n != e.cfg.Dimensions {
			return nil, llmhttp.Malformed(provider, fmt.Errorf("embedding %d has %d dimensions, want %d", i, n, e.cfg.Dimensions))
		}
		out[i] = em.Values
		if len(em.Values) != nativeDimensions { // gemini-embedding-001 截断后的向量需自行归一化，其他模型重复归一化无影响
			normalize(out[i])
		}
	}
	return out, nil
}

func normalize(v []float32) {
	var sum float64
	for _, x := range v {
		sum += float64(x) * float64(x)
	}
	if sum == 0 {
		return
	}
	n := math.Sqrt(sum)
	for i := range v {
		v[i] = float32(float64(v[i]) / n)
	}
}
