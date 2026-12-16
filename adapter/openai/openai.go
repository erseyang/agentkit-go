// Package openai 是纯标准库实现的 OpenAI 兼容流式文本 Provider，
// 覆盖 OpenAI、千问兼容模式、DeepSeek 等 /chat/completions 接口。
package openai

import (
	"context"
	"errors"
	"iter"
	"net/http"
	"time"

	"go.qbxhub.com/agentkit-go/port"
)

// Config 是客户端配置。
type Config struct {
	BaseURL    string // 如 https://api.openai.com/v1、https://dashscope.aliyuncs.com/compatible-mode/v1
	APIKey     string
	Model      string
	HTTPClient *http.Client // 为空时使用带超时的默认客户端
	// Capabilities 声明模型能力（是否支持原生 json_schema 等），因厂商而异。
	Capabilities port.LLMCapabilities
}

// Client 实现 port.LLM。
type Client struct {
	cfg Config
}

var _ port.LLM = (*Client)(nil)

// New 创建客户端。
func New(cfg Config) *Client {
	if cfg.HTTPClient == nil {
		cfg.HTTPClient = &http.Client{Timeout: 5 * time.Minute}
	}
	return &Client{cfg: cfg}
}

// Capabilities 实现 port.LLM。
func (c *Client) Capabilities() port.LLMCapabilities { return c.cfg.Capabilities }

// Stream 实现 port.LLM。
//
// TODO(M1)：net/http + SSE 解析；文本 / 思考增量；并发 ToolCall 碎片按 index 拼接；
// reasoning_content 等写入 ProviderMeta；HTTP 状态码映射为可判别错误；
// 消费端 break 时关闭响应体。
func (c *Client) Stream(ctx context.Context, req port.ChatRequest) iter.Seq2[port.ChatChunk, error] {
	return func(yield func(port.ChatChunk, error) bool) {
		yield(port.ChatChunk{}, errors.New("openai: Stream not implemented yet (M1)"))
	}
}
