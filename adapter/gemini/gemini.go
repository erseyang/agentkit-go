// Package gemini 是纯标准库实现的 Google Gemini API 适配器：
// generateContent 流式对话（Client）与向量化（Embedder）。
//
// 字段依据官方文档（v1beta）：
// https://aistudio.google.com/api-reference/generate-content/stream-generate-content.md
package gemini

import (
	"context"
	"iter"
	"net/http"
	"net/url"
	"strings"

	"go.qbxhub.com/agentkit-go/adapter/internal/llmhttp"
	"go.qbxhub.com/agentkit-go/port"
)

const (
	provider       = "gemini"
	defaultBaseURL = "https://generativelanguage.googleapis.com/v1beta"
)

// Config 是客户端配置。
type Config struct {
	// BaseURL 默认 https://generativelanguage.googleapis.com/v1beta（含版本号）。
	BaseURL string
	APIKey  string
	Model   string // 如 gemini-4-hydrogen，可带 models/ 前缀
	// Headers 是附加请求头，可覆盖默认请求头。
	Headers map[string]string
	// HTTPClient 为空时使用默认客户端（不设整体超时，由 ctx 控制；响应头超时 2 分钟）。
	HTTPClient *http.Client
	// Capabilities 为空时声明支持原生 JSON Schema、图片与思考。
	// 注意：原生 JSON Schema 与工具同时使用仅 Gemini 3 及以上支持（预览），
	// 更早的模型同时使用二者时应把 NativeJSONSchema 设为 false。
	Capabilities *port.LLMCapabilities
	// Thinking 控制思考，为空时使用模型默认行为（不返回思考内容）。
	Thinking *Thinking
}

// Thinking 是思考配置，对应 generationConfig.thinkingConfig。Level 与 Budget 不能同时设置。
type Thinking struct {
	IncludeThoughts bool   `json:"includeThoughts,omitempty"` // 返回思考摘要
	Level           string `json:"thinkingLevel,omitempty"`   // Gemini 3 及以上：minimal、low、medium、high 等
	Budget          *int   `json:"thinkingBudget,omitempty"`  // Gemini 2.5：Token 数，0 关闭，-1 动态
}

// Client 实现 port.LLM。
type Client struct {
	cfg  Config
	caps port.LLMCapabilities
}

var _ port.LLM = (*Client)(nil)

// New 创建客户端。
func New(cfg Config) *Client {
	if cfg.BaseURL == "" {
		cfg.BaseURL = defaultBaseURL
	}
	cfg.BaseURL = strings.TrimRight(cfg.BaseURL, "/")
	if cfg.HTTPClient == nil {
		cfg.HTTPClient = llmhttp.StreamClient()
	}
	c := &Client{cfg: cfg, caps: port.LLMCapabilities{NativeJSONSchema: true, Vision: true, Reasoning: true}}
	if cfg.Capabilities != nil {
		c.caps = *cfg.Capabilities
	}
	return c
}

// Capabilities 实现 port.LLM。
func (c *Client) Capabilities() port.LLMCapabilities { return c.caps }

// Stream 实现 port.LLM。
//
// 文本与思考增量逐个推送；ToolCall 与 Usage、FinishReason、ProviderMeta 在最后一个 chunk 给出。
// 消费端停止迭代或 ctx 取消时关闭响应体。失败时返回 *port.ProviderError。
func (c *Client) Stream(ctx context.Context, req port.ChatRequest) iter.Seq2[port.ChatChunk, error] {
	return func(yield func(port.ChatChunk, error) bool) {
		llmhttp.Stream(ctx, provider, yield, func(emit func(port.ChatChunk) bool) error {
			model, body, err := c.buildRequest(req)
			if err != nil {
				return llmhttp.BadRequest(provider, err)
			}
			ep := llmhttp.Endpoint{Provider: provider, Client: c.cfg.HTTPClient, ParseError: parseError}
			resp, err := ep.Post(ctx, modelURL(c.cfg.BaseURL, model, "streamGenerateContent")+"?alt=sse", body,
				map[string]string{"Accept": "text/event-stream"}, authHeader(c.cfg.APIKey), c.cfg.Headers)
			if err != nil {
				return err
			}
			defer resp.Body.Close()
			return readStream(resp.Body, emit)
		})
	}
}

// authHeader 通过请求头而不是 URL 参数传递密钥，避免密钥进入日志与错误信息。
func authHeader(key string) map[string]string {
	if key == "" {
		return nil
	}
	return map[string]string{"x-goog-api-key": key}
}

func modelID(model string) string { return strings.TrimPrefix(model, "models/") }

func modelURL(base, model, method string) string {
	return base + "/models/" + url.PathEscape(model) + ":" + method
}
