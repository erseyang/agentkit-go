package anthropic

import (
	"encoding/json"
	"strings"

	"go.qbxhub.com/agentkit-go/adapter/internal/llmhttp"
	"go.qbxhub.com/agentkit-go/core/conversation"
)

// MetaThinking 是思考内容在 Message.ProviderMeta 中的键。
//
// 值是本条消息内容块的顺序记录：思考块保存原文（含签名），文本块只记录长度，工具调用只记录 ID，
// 正文仍以 Message 为准。这样既能按原顺序回传，也不会让已脱敏或改写的正文通过这里重新出现。
const MetaThinking = "anthropic.thinking"

type metaRecord struct {
	TextSum string      `json:"text_sum"` // 完整正文的摘要
	Blocks  []metaBlock `json:"blocks"`
}

type metaBlock struct {
	Type      string `json:"type"`
	Thinking  string `json:"thinking,omitempty"`
	Signature string `json:"signature,omitempty"`
	Data      string `json:"data,omitempty"`
	Len       int    `json:"len,omitempty"` // 文本块的字节数
	ID        string `json:"id,omitempty"`  // 工具调用 ID
}

// encodeMeta 没有思考内容时返回 nil。
func encodeMeta(text string, blocks []metaBlock) map[string]json.RawMessage {
	for _, b := range blocks {
		if b.Type == "thinking" || b.Type == "redacted_thinking" {
			raw, _ := json.Marshal(metaRecord{TextSum: llmhttp.TextSum(text), Blocks: blocks})
			return map[string]json.RawMessage{MetaThinking: raw}
		}
	}
	return nil
}

// replay 按记录重建内容块；记录缺失、无法解析或与正文、工具调用对不上时返回 false。
func replay(raw json.RawMessage, text string, calls map[string]wireBlock) ([]wireBlock, bool) {
	var meta metaRecord
	if len(raw) == 0 || json.Unmarshal(raw, &meta) != nil || meta.TextSum != llmhttp.TextSum(text) {
		return nil, false
	}
	var out []wireBlock
	seen := 0
	for _, b := range meta.Blocks {
		switch b.Type {
		case "thinking":
			out = append(out, wireBlock{Type: b.Type, Thinking: &b.Thinking, Signature: &b.Signature})
		case "redacted_thinking":
			out = append(out, wireBlock{Type: b.Type, Data: b.Data})
		case "text":
			if b.Len <= 0 || b.Len > len(text) {
				return nil, false
			}
			out = append(out, wireBlock{Type: "text", Text: text[:b.Len]})
			text = text[b.Len:]
		case "tool_use":
			call, ok := calls[b.ID]
			if !ok {
				return nil, false
			}
			out = append(out, call)
			seen++
		default:
			return nil, false
		}
	}
	return out, text == "" && seen == len(calls)
}

// blockBuilder 累积一个响应内容块。
type blockBuilder struct {
	typ, id, name, data, signature string
	start                          json.RawMessage // content_block_start 中的 input
	buf                            strings.Builder // 文本、思考或工具参数
}

func (b *blockBuilder) toolCall() conversation.ToolCall {
	args := strings.TrimSpace(b.buf.String())
	if args == "" {
		if args = string(b.start); args == "" || args == "null" {
			args = "{}"
		}
	}
	return conversation.ToolCall{ID: b.id, Name: b.name, Arguments: json.RawMessage(args)}
}
