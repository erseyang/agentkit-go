package anthropic

import (
	"encoding/json"
	"io"
	"net/http"
	"strings"

	"go.qbxhub.com/agentkit-go/adapter/internal/llmhttp"
	"go.qbxhub.com/agentkit-go/core/conversation"
	"go.qbxhub.com/agentkit-go/port"
)

type wireEvent struct {
	Type    string `json:"type"`
	Index   int    `json:"index"`
	Message struct {
		Usage *wireUsage `json:"usage"`
	} `json:"message"`
	ContentBlock struct {
		Type      string          `json:"type"`
		ID        string          `json:"id"`
		Name      string          `json:"name"`
		Input     json.RawMessage `json:"input"`
		Text      string          `json:"text"`
		Thinking  string          `json:"thinking"`
		Signature string          `json:"signature"`
		Data      string          `json:"data"`
	} `json:"content_block"`
	Delta struct {
		Type        string `json:"type"`
		Text        string `json:"text"`
		Thinking    string `json:"thinking"`
		Signature   string `json:"signature"`
		PartialJSON string `json:"partial_json"`
		StopReason  string `json:"stop_reason"`
	} `json:"delta"`
	Usage *wireUsage `json:"usage"`
	Error *wireError `json:"error"`
}

// wireUsage 的字段用指针：message_delta 中的数值是累计值，只覆盖给出的字段。
type wireUsage struct {
	InputTokens         *int `json:"input_tokens"`
	CacheReadTokens     *int `json:"cache_read_input_tokens"`
	CacheCreationTokens *int `json:"cache_creation_input_tokens"`
	OutputTokens        *int `json:"output_tokens"`
	OutputTokensDetails *struct {
		ThinkingTokens int `json:"thinking_tokens"`
	} `json:"output_tokens_details"`
}

type usageAcc struct {
	seen                                   bool
	input, cacheRead, cacheWrite, out, thk int
}

func (a *usageAcc) merge(u *wireUsage) {
	if u == nil {
		return
	}
	a.seen = true
	for _, f := range []struct {
		dst *int
		src *int
	}{{&a.input, u.InputTokens}, {&a.cacheRead, u.CacheReadTokens}, {&a.cacheWrite, u.CacheCreationTokens}, {&a.out, u.OutputTokens}} {
		if f.src != nil {
			*f.dst = *f.src
		}
	}
	if u.OutputTokensDetails != nil {
		a.thk = u.OutputTokensDetails.ThinkingTokens
	}
}

// domain：接口的 input_tokens 不含缓存部分，这里统一为“输入总量，缓存命中是其子集”。
func (a *usageAcc) domain() *conversation.Usage {
	if !a.seen {
		return nil
	}
	return &conversation.Usage{
		PromptTokens:     a.input + a.cacheRead + a.cacheWrite,
		CompletionTokens: a.out,
		CachedTokens:     a.cacheRead,
		ReasoningTokens:  a.thk,
	}
}

func readStream(r io.Reader, emit func(port.ChatChunk) bool) error {
	var (
		blocks  []*blockBuilder
		byIndex = map[int]*blockBuilder{}
		usage   usageAcc
		stop    string
		done    bool
		stopped bool
	)
	push := func(ch port.ChatChunk) (bool, error) {
		if ch.TextDelta == "" && ch.ReasoningDelta == "" {
			return true, nil
		}
		stopped = !emit(ch)
		return !stopped, nil
	}
	err := llmhttp.ReadSSE(r, func(data string) (bool, error) {
		var ev wireEvent
		if err := json.Unmarshal([]byte(data), &ev); err != nil {
			return false, llmhttp.Malformed(provider, err)
		}
		switch ev.Type {
		case "message_start":
			usage.merge(ev.Message.Usage)
		case "content_block_start":
			cb := ev.ContentBlock
			b := &blockBuilder{typ: cb.Type, id: cb.ID, name: cb.Name, start: cb.Input, data: cb.Data, signature: cb.Signature}
			blocks = append(blocks, b)
			byIndex[ev.Index] = b
			b.buf.WriteString(cb.Text + cb.Thinking)
			return push(port.ChatChunk{TextDelta: cb.Text, ReasoningDelta: cb.Thinking})
		case "content_block_delta":
			b := byIndex[ev.Index]
			if b == nil {
				return true, nil
			}
			switch ev.Delta.Type {
			case "text_delta":
				b.buf.WriteString(ev.Delta.Text)
				return push(port.ChatChunk{TextDelta: ev.Delta.Text})
			case "thinking_delta":
				b.buf.WriteString(ev.Delta.Thinking)
				return push(port.ChatChunk{ReasoningDelta: ev.Delta.Thinking})
			case "signature_delta":
				b.signature += ev.Delta.Signature
			case "input_json_delta":
				b.buf.WriteString(ev.Delta.PartialJSON)
			}
		case "message_delta":
			usage.merge(ev.Usage)
			if ev.Delta.StopReason != "" {
				stop = ev.Delta.StopReason
			}
		case "message_stop":
			done = true
			return false, nil
		case "error":
			e := wireError{}
			if ev.Error != nil {
				e = *ev.Error
			}
			return false, e.unified(http.StatusOK)
		}
		return true, nil // ping 与未知事件忽略
	})
	if err != nil || stopped {
		return err
	}
	if !done && stop == "" {
		return llmhttp.Truncated(provider)
	}

	var calls []conversation.ToolCall
	var meta []metaBlock
	var text strings.Builder
	for _, b := range blocks {
		switch b.typ {
		case "text":
			if n := b.buf.Len(); n > 0 {
				text.WriteString(b.buf.String())
				meta = append(meta, metaBlock{Type: b.typ, Len: n})
			}
		case "thinking":
			meta = append(meta, metaBlock{Type: b.typ, Thinking: b.buf.String(), Signature: b.signature})
		case "redacted_thinking":
			meta = append(meta, metaBlock{Type: b.typ, Data: b.data})
		case "tool_use":
			calls = append(calls, b.toolCall())
			meta = append(meta, metaBlock{Type: b.typ, ID: b.id})
		}
	}
	final := port.ChatChunk{Usage: usage.domain(), FinishReason: finishReason(stop)}
	// 只有 stop_reason 为 tool_use 时工具调用才完整可执行，其他情况下可能被截断。
	if stop == "tool_use" {
		final.ToolCalls = calls
	}
	if stop == "tool_use" || len(calls) == 0 {
		final.ProviderMeta = encodeMeta(text.String(), meta)
	}
	if !emit(final) {
		return nil
	}
	return stopError(stop, len(calls) > 0)
}

func finishReason(stop string) string {
	switch stop {
	case "end_turn", "stop_sequence":
		return port.FinishStop
	case "tool_use":
		return port.FinishToolCalls
	case "max_tokens", "model_context_window_exceeded":
		return port.FinishLength
	case "refusal":
		return port.FinishContentFilter
	}
	return stop
}

// stopError 处理响应正常结束但结果不可用的情况，避免上层把它当成最终答复。
func stopError(stop string, hasCalls bool) error {
	pe := &port.ProviderError{Provider: provider, StatusCode: http.StatusOK, Code: stop}
	switch {
	case stop == "schema_enforcement_failed":
		pe.Kind, pe.Retryable = port.ErrorServer, true
		pe.Message = "output never matched the JSON schema"
	case stop == "max_tokens" && hasCalls:
		pe.Kind = port.ErrorBadRequest
		pe.Message = "output was cut off during a tool call; raise MaxTokens"
	case stop == "model_context_window_exceeded" && hasCalls:
		pe.Kind = port.ErrorContextLength
		pe.Message = "context window was filled during a tool call"
	default:
		return nil
	}
	return pe
}
