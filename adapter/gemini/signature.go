package gemini

import (
	"encoding/json"

	"go.qbxhub.com/agentkit-go/adapter/internal/llmhttp"
	"go.qbxhub.com/agentkit-go/core/conversation"
)

// MetaParts 是思考签名在 Message.ProviderMeta 中的键。
//
// 值是本条消息各 part 的顺序记录：签名保存原文，文本只记录长度，函数调用只记录 ID，
// 正文仍以 Message 为准（已脱敏或改写的正文不会通过这里重新出现）。
const MetaParts = "gemini.parts"

// skipSignature 是官方文档给出的占位签名，用于其他模型产生、因此没有签名的函数调用。
const skipSignature = "skip_thought_signature_validator"

type metaRecord struct {
	TextSum string     `json:"text_sum"` // 完整正文的摘要
	Parts   []metaPart `json:"parts"`
}

type metaPart struct {
	Kind      string `json:"kind"`                // text、thought、call
	Len       int    `json:"len,omitempty"`       // text：字节数
	Text      string `json:"text,omitempty"`      // thought：带签名的思考内容
	ID        string `json:"id,omitempty"`        // call：ToolCall.ID
	VendorID  bool   `json:"vendor_id,omitempty"` // call：ID 由服务端给出，回传时必须带上
	Signature string `json:"signature,omitempty"`
}

// encodeMeta 没有需要回传的内容时返回 nil。
func encodeMeta(text string, parts []metaPart) map[string]json.RawMessage {
	for _, p := range parts {
		if p.Signature != "" || p.VendorID {
			raw, _ := json.Marshal(metaRecord{TextSum: llmhttp.TextSum(text), Parts: parts})
			return map[string]json.RawMessage{MetaParts: raw}
		}
	}
	return nil
}

// assistantParts 还原助手消息，并把发送的调用登记到 sent，供工具结果引用。
func assistantParts(m conversation.Message, sent map[string]wireFunctionCall, signed bool) []wirePart {
	var meta metaRecord
	if raw := m.ProviderMeta[MetaParts]; len(raw) > 0 && json.Unmarshal(raw, &meta) != nil {
		meta = metaRecord{}
	}
	calls := make(map[string]wirePart, len(m.ToolCalls))
	for _, tc := range m.ToolCalls {
		fc := wireFunctionCall{Name: tc.Name, Args: llmhttp.ObjectArgs(tc.Arguments)}
		part := wirePart{}
		for _, p := range meta.Parts {
			if p.Kind == "call" && p.ID == tc.ID {
				if p.VendorID {
					fc.ID = tc.ID
				}
				part.ThoughtSignature = p.Signature
			}
		}
		part.FunctionCall = &fc
		calls[tc.ID] = part
		sent[tc.ID] = fc
	}
	text := m.Text()
	out, ok := replay(meta, text, calls)
	if !ok { // 没有记录，或历史被裁剪、改写：文本在前，调用各自保留签名
		out = nil
		if text != "" {
			out = append(out, wirePart{Text: &text})
		}
		for _, tc := range m.ToolCalls {
			out = append(out, calls[tc.ID])
		}
	}
	if signed {
		for i := range out {
			if out[i].FunctionCall != nil { // 只校验第一个函数调用
				if out[i].ThoughtSignature == "" {
					out[i].ThoughtSignature = skipSignature
				}
				break
			}
		}
	}
	return out
}

// replay 按记录重建 part 序列；与正文或工具调用对不上时返回 false。
func replay(meta metaRecord, text string, calls map[string]wirePart) ([]wirePart, bool) {
	if len(meta.Parts) == 0 || meta.TextSum != llmhttp.TextSum(text) {
		return nil, false
	}
	var out []wirePart
	seen := 0
	for _, p := range meta.Parts {
		switch p.Kind {
		case "text":
			if p.Len < 0 || p.Len > len(text) {
				return nil, false
			}
			s := text[:p.Len]
			text = text[p.Len:]
			out = append(out, wirePart{Text: &s, ThoughtSignature: p.Signature})
		case "thought":
			out = append(out, wirePart{Text: &p.Text, Thought: true, ThoughtSignature: p.Signature})
		case "call":
			part, ok := calls[p.ID]
			if !ok {
				return nil, false
			}
			out = append(out, part)
			seen++
		default:
			return nil, false
		}
	}
	return out, text == "" && seen == len(calls)
}

// partLog 在读取响应流时记录 part 顺序。
type partLog struct{ parts []metaPart }

// addText 合并相邻且都不带签名的文本；带签名的 part 不能与其他 part 合并。
func (l *partLog) addText(n int, sig string) {
	if n == 0 && sig == "" {
		return
	}
	if k := len(l.parts); sig == "" && k > 0 && l.parts[k-1].Kind == "text" && l.parts[k-1].Signature == "" {
		l.parts[k-1].Len += n
		return
	}
	l.parts = append(l.parts, metaPart{Kind: "text", Len: n, Signature: sig})
}

// addThought 只保留带签名的思考内容；不带签名的摘要仅供展示。
func (l *partLog) addThought(text, sig string) {
	if sig != "" {
		l.parts = append(l.parts, metaPart{Kind: "thought", Text: text, Signature: sig})
	}
}

func (l *partLog) addCall(id string, vendorID bool, sig string) {
	l.parts = append(l.parts, metaPart{Kind: "call", ID: id, VendorID: vendorID, Signature: sig})
}
