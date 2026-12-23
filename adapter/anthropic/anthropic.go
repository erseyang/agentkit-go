// Package anthropic 是纯标准库实现的 Anthropic Messages API 流式 Provider。
//
// 字段依据官方文档（API 版本 2026-10-21）：
// https://platform.claude.com/docs/en/build-with-claude/streaming
package anthropic

import (
	"context"
	"errors"
	"iter"
	"net/http"
	"strings"

	"go.qbxhub.com/agentkit-go/adapter/internal/llmhttp"
	"go.qbxhub.com/agentkit-go/port"
)

const (
	provider       = "anthropic"
	defaultBaseURL = "https://api.anthropic.com"
	// defaultVersion 是默认的 anthropic-version。
	defaultVersion = "2026-10-21"
	// lastSamplingVersion 是最后一个接受 temperature 的 API 版本。
	lastSamplingVersion = "2023-06-01"
	defaultMaxTokens    = 32000

	betaBlockBinding = "thinking-binding-controls-2026-08-01"
)

// Config 是客户端配置。
type Config struct {
	// BaseURL 默认 https://api.anthropic.com（末尾带不带 /v1 均可）。
	BaseURL string
	APIKey  string
	Model   string // 如 claude-opus-5-6
	// Headers 是附加请求头，可覆盖默认请求头（如用 Authorization 代替 x-api-key 时把 APIKey 留空）。
	Headers map[string]string
	// HTTPClient 为空时使用默认客户端（不设整体超时，由 ctx 控制；响应头超时 2 分钟）。
	HTTPClient *http.Client
	// Capabilities 为空时声明支持原生 JSON Schema、图片与思考。
	// 原生 JSON Schema 只支持部分关键字（如不支持 minimum、任意键的 map），
	// 不满足时把 NativeJSONSchema 设为 false，由框架改用提示词约束加校验。
	Capabilities *port.LLMCapabilities

	// MaxTokens 是请求未指定时的输出上限（思考也计入），默认 32000。
	MaxTokens int
	// Thinking 控制思考，为空时使用模型默认行为。多数新模型默认不返回思考文本，
	// 需要显示思考过程时设为 &Thinking{Type: "adaptive", Display: "summarized"}。
	Thinking *Thinking
	// Effort 控制思考与输出的投入程度：low、medium、high、xhigh、max。为空时使用模型默认值。
	Effort string
	// CacheControl 为 true 时启用自动提示词缓存。
	CacheControl bool
	// DropInvalidThinking 为 true 时，让服务端丢弃因历史变化而失效的思考内容
	// （使用 beta 请求头 thinking-binding-controls-2026-08-01，仅在思考未关闭时生效）。
	//
	// 新模型的思考内容与其之前的系统提示、工具和消息绑定，上下文压缩等修改会使其失效并返回 400。
	// 不设置时，适配器遇到该错误会去掉全部思考内容重试一次：无需 beta，
	// 但此后每次调用都多一次失败的请求，并丢弃仍然有效的思考。会触发上下文压缩的长会话建议开启。
	DropInvalidThinking bool
	// Version 是 anthropic-version 请求头，默认 2026-10-21。该版本对所有模型都不接受 temperature，
	// 因此 ChatRequest.Temperature 会被忽略；仅当设为 2023-06-01 时才发送（且新模型仍可能拒绝）。
	Version string
}

// Thinking 是思考配置，字段含义见官方文档 thinking 参数。
type Thinking struct {
	Type         string // adaptive、disabled；仅支持预算式思考的旧模型用 enabled
	Display      string // summarized、omitted 等，为空时使用模型默认值
	BudgetTokens int    // 仅用于 Type 为 enabled 的旧模型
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
	cfg.BaseURL = strings.TrimSuffix(strings.TrimRight(cfg.BaseURL, "/"), "/v1")
	if cfg.HTTPClient == nil {
		cfg.HTTPClient = llmhttp.StreamClient()
	}
	if cfg.MaxTokens <= 0 {
		cfg.MaxTokens = defaultMaxTokens
	}
	if cfg.Version == "" {
		cfg.Version = defaultVersion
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
// 文本与思考增量逐个推送；完整的 ToolCall 与 Usage、FinishReason、ProviderMeta 在最后一个 chunk 给出。
// 消费端停止迭代或 ctx 取消时关闭响应体。失败时返回 *port.ProviderError。
func (c *Client) Stream(ctx context.Context, req port.ChatRequest) iter.Seq2[port.ChatChunk, error] {
	return func(yield func(port.ChatChunk, error) bool) {
		llmhttp.Stream(ctx, provider, yield, func(emit func(port.ChatChunk) bool) error {
			resp, err := c.open(ctx, req, true)
			if err != nil && isStaleThinking(err) {
				resp, err = c.open(ctx, req, false)
			}
			if err != nil {
				return err
			}
			defer resp.Body.Close()
			return readStream(resp.Body, emit)
		})
	}
}

func (c *Client) open(ctx context.Context, req port.ChatRequest, withThinking bool) (*http.Response, error) {
	body, err := c.buildRequest(req, withThinking)
	if err != nil {
		return nil, llmhttp.BadRequest(provider, err)
	}
	h := map[string]string{"Accept": "text/event-stream", "anthropic-version": c.cfg.Version}
	if c.cfg.APIKey != "" {
		h["x-api-key"] = c.cfg.APIKey
	}
	extra := make(map[string]string, len(c.cfg.Headers))
	for k, v := range c.cfg.Headers {
		extra[http.CanonicalHeaderKey(k)] = v
	}
	if c.dropBlocks() {
		h["anthropic-beta"] = betaBlockBinding
		// 调用方也设置了 beta 时合并，避免互相覆盖。
		if v := extra["Anthropic-Beta"]; v != "" && !strings.Contains(v, betaBlockBinding) {
			extra["Anthropic-Beta"] = v + "," + betaBlockBinding
		}
	}
	ep := llmhttp.Endpoint{Provider: provider, Client: c.cfg.HTTPClient, ParseError: parseError}
	return ep.Post(ctx, c.cfg.BaseURL+"/v1/messages", body, h, extra)
}

// dropBlocks 报告是否发送 block_binding；该设置只能与 adaptive 思考一起使用。
func (c *Client) dropBlocks() bool {
	return c.cfg.DropInvalidThinking && (c.cfg.Thinking == nil || c.cfg.Thinking.Type == "adaptive")
}

// isStaleThinking 判断错误是否为“思考内容与当前对话不符”。官方文档说明该错误没有专用错误码，
// 只能匹配这句信息。
func isStaleThinking(err error) bool {
	var pe *port.ProviderError
	return errors.As(err, &pe) && pe.StatusCode == http.StatusBadRequest &&
		strings.Contains(pe.Message, "The block is bound to a different conversation")
}
