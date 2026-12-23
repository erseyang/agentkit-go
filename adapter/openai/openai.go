// Package openai 是纯标准库实现的 OpenAI 兼容流式文本 Provider，
// 覆盖 OpenAI、千问兼容模式、DeepSeek、Ollama（/v1）等 /chat/completions 接口。
package openai

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"iter"
	"net/http"
	"strings"

	"go.qbxhub.com/agentkit-go/adapter/internal/llmhttp"
	"go.qbxhub.com/agentkit-go/core/conversation"
	"go.qbxhub.com/agentkit-go/port"
)

// MetaReasoningContent 是思考内容在 Message.ProviderMeta 中的键。
const MetaReasoningContent = "reasoning_content"

// Config 是客户端配置。
type Config struct {
	// BaseURL 如 https://api.openai.com/v1、
	// https://dashscope.aliyuncs.com/compatible-mode/v1、http://localhost:11434/v1（Ollama）。
	BaseURL string
	APIKey  string // Ollama 等本地服务可留空
	Model   string
	// Headers 是附加请求头。
	Headers map[string]string
	// HTTPClient 为空时使用默认客户端（不设整体超时，由 ctx 控制；响应头超时 2 分钟）。
	HTTPClient *http.Client
	// Capabilities 声明模型能力（是否支持原生 json_schema 等），因厂商而异。
	Capabilities port.LLMCapabilities
	// SendReasoningBack 为 true 时把历史助手消息的 reasoning_content 回传给厂商
	// （部分厂商的思考模式工具调用要求回传，部分厂商回传会报错，默认不回传）。
	SendReasoningBack bool
	// DisableStreamUsage 为 true 时不发送 stream_options.include_usage（个别兼容服务不支持）。
	DisableStreamUsage bool
}

// Client 实现 port.LLM。
type Client struct {
	cfg Config
}

var _ port.LLM = (*Client)(nil)

// New 创建客户端。
func New(cfg Config) *Client {
	if cfg.HTTPClient == nil {
		cfg.HTTPClient = llmhttp.StreamClient()
	}
	cfg.BaseURL = strings.TrimRight(cfg.BaseURL, "/")
	return &Client{cfg: cfg}
}

// Capabilities 实现 port.LLM。
func (c *Client) Capabilities() port.LLMCapabilities { return c.cfg.Capabilities }

// Stream 实现 port.LLM。
//
// 文本与思考增量逐个推送；ToolCall 碎片按 index 拼接，完整调用与 Usage、
// FinishReason、ProviderMeta 一起在最后一个 chunk 给出。消费端停止迭代或 ctx
// 取消时关闭响应体。失败时返回 *port.ProviderError（厂商错误可继续用 *APIError 与 Err* 判别）。
func (c *Client) Stream(ctx context.Context, req port.ChatRequest) iter.Seq2[port.ChatChunk, error] {
	return func(yield func(port.ChatChunk, error) bool) {
		llmhttp.Stream(ctx, provider, yield, func(emit func(port.ChatChunk) bool) error {
			body, err := c.buildRequest(req)
			if err != nil {
				return llmhttp.BadRequest(provider, err)
			}
			ep := llmhttp.Endpoint{Provider: provider, Client: c.cfg.HTTPClient, ParseError: newAPIError}
			resp, err := ep.Post(ctx, c.cfg.BaseURL+"/chat/completions", body,
				map[string]string{"Accept": "text/event-stream"}, authHeader(c.cfg.APIKey), c.cfg.Headers)
			if err != nil {
				return err
			}
			defer resp.Body.Close()
			return readStream(resp.Body, emit)
		})
	}
}

func authHeader(key string) map[string]string {
	if key == "" {
		return nil
	}
	return map[string]string{"Authorization": "Bearer " + key}
}

// ---- 响应流解析 ----

type wireChunk struct {
	Choices []struct {
		Delta struct {
			Content          string         `json:"content"`
			ReasoningContent string         `json:"reasoning_content"` // DeepSeek / 千问
			Reasoning        string         `json:"reasoning"`         // Ollama 等
			ToolCalls        []wireToolCall `json:"tool_calls"`
		} `json:"delta"`
		FinishReason *string `json:"finish_reason"`
	} `json:"choices"`
	Usage *wireUsage     `json:"usage"`
	Error *wireErrorBody `json:"error"`
}

type wireToolCall struct {
	Index    *int   `json:"index,omitempty"`
	ID       string `json:"id,omitempty"`
	Type     string `json:"type,omitempty"`
	Function struct {
		Name      string `json:"name"`
		Arguments string `json:"arguments"`
	} `json:"function"`
}

type wireUsage struct {
	PromptTokens        int `json:"prompt_tokens"`
	CompletionTokens    int `json:"completion_tokens"`
	PromptTokensDetails *struct {
		CachedTokens int `json:"cached_tokens"`
	} `json:"prompt_tokens_details"`
	CompletionTokensDetails *struct {
		ReasoningTokens int `json:"reasoning_tokens"`
	} `json:"completion_tokens_details"`
	PromptCacheHitTokens int `json:"prompt_cache_hit_tokens"` // DeepSeek
}

type toolBuilder struct {
	index int
	id    string
	name  string
	args  strings.Builder
}

// toolAssembler 按 index 拼接并发 ToolCall 碎片。
// 兼容不带 index 的实现（如部分 Ollama 版本）：无 index 时按 id 区分，id 为空则续接上一个。
type toolAssembler struct {
	calls []*toolBuilder
}

func (a *toolAssembler) add(tc wireToolCall) {
	var b *toolBuilder
	switch {
	case tc.Index != nil:
		for _, x := range a.calls {
			if x.index == *tc.Index && (tc.ID == "" || x.id == "" || x.id == tc.ID) {
				b = x
			}
		}
	case tc.ID == "" && len(a.calls) > 0:
		b = a.calls[len(a.calls)-1]
	}
	if b == nil {
		idx := len(a.calls)
		if tc.Index != nil {
			idx = *tc.Index
		}
		b = &toolBuilder{index: idx}
		a.calls = append(a.calls, b)
	}
	if tc.ID != "" {
		b.id = tc.ID
	}
	b.name += tc.Function.Name
	b.args.WriteString(tc.Function.Arguments)
}

func (a *toolAssembler) result() []conversation.ToolCall {
	out := make([]conversation.ToolCall, 0, len(a.calls))
	for i, b := range a.calls {
		args := strings.TrimSpace(b.args.String())
		if args == "" {
			args = "{}"
		}
		id := b.id
		if id == "" {
			id = fmt.Sprintf("call_%d", i)
		}
		out = append(out, conversation.ToolCall{ID: id, Name: b.name, Arguments: json.RawMessage(args)})
	}
	return out
}

func readStream(r io.Reader, emit func(port.ChatChunk) bool) error {
	var (
		tools     toolAssembler
		reasoning strings.Builder
		usage     *conversation.Usage
		finish    string
		done      bool
		stopped   bool
	)
	err := llmhttp.ReadSSE(r, func(data string) (bool, error) {
		if data == "[DONE]" {
			done = true
			return false, nil
		}
		var ch wireChunk
		if err := json.Unmarshal([]byte(data), &ch); err != nil {
			return false, llmhttp.Malformed(provider, err)
		}
		if ch.Error != nil {
			return false, (&APIError{StatusCode: http.StatusOK, Type: ch.Error.Type, Code: ch.Error.codeString(), Message: ch.Error.Message}).unified()
		}
		if ch.Usage != nil {
			usage = ch.Usage.toDomain()
		}
		for _, choice := range ch.Choices {
			d := choice.Delta
			r := d.ReasoningContent + d.Reasoning
			if r != "" || d.Content != "" {
				reasoning.WriteString(r)
				if !emit(port.ChatChunk{ReasoningDelta: r, TextDelta: d.Content}) {
					stopped = true
					return false, nil
				}
			}
			for _, tc := range d.ToolCalls {
				tools.add(tc)
			}
			if choice.FinishReason != nil && *choice.FinishReason != "" {
				finish = *choice.FinishReason
			}
		}
		return true, nil
	})
	if err != nil || stopped {
		return err
	}
	if !done && finish == "" {
		return llmhttp.Truncated(provider)
	}

	final := port.ChatChunk{FinishReason: finish, Usage: usage}
	if len(tools.calls) > 0 {
		final.ToolCalls = tools.result()
	}
	if reasoning.Len() > 0 {
		b, _ := json.Marshal(reasoning.String())
		final.ProviderMeta = map[string]json.RawMessage{MetaReasoningContent: b}
	}
	emit(final)
	return nil
}

func (u *wireUsage) toDomain() *conversation.Usage {
	out := &conversation.Usage{PromptTokens: u.PromptTokens, CompletionTokens: u.CompletionTokens, CachedTokens: u.PromptCacheHitTokens}
	if d := u.PromptTokensDetails; d != nil && d.CachedTokens > 0 {
		out.CachedTokens = d.CachedTokens
	}
	if d := u.CompletionTokensDetails; d != nil {
		out.ReasoningTokens = d.ReasoningTokens
	}
	return out
}
