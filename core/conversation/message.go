// Package conversation 定义会话上下文：多模态消息、原子轮次 Turn 与 Session 聚合。
//
// 本包只依赖 Go 标准库。
package conversation

import (
	"encoding/json"
	"strings"
)

// Role 是消息角色。
type Role string

const (
	RoleSystem    Role = "system"
	RoleUser      Role = "user"
	RoleAssistant Role = "assistant"
	RoleTool      Role = "tool"
)

// PartType 是多模态内容片段的类型。
type PartType string

const (
	PartText  PartType = "text"
	PartImage PartType = "image"
	PartAudio PartType = "audio"
	PartFile  PartType = "file"
)

// ContentPart 是一条消息中的一个内容片段。
// 二进制内容可放 Data（JSON 中以 base64 编码），也可只给 URL。
type ContentPart struct {
	Type     PartType `json:"type"`
	Text     string   `json:"text,omitempty"`
	URL      string   `json:"url,omitempty"`
	MIMEType string   `json:"mime_type,omitempty"`
	Data     []byte   `json:"data,omitempty"`
}

// TextPart 构造文本片段。
func TextPart(text string) ContentPart { return ContentPart{Type: PartText, Text: text} }

// ToolCall 是模型发起的一次工具调用（参数已由适配器拼接完整）。
type ToolCall struct {
	ID        string          `json:"id"`
	Name      string          `json:"name"`
	Arguments json.RawMessage `json:"arguments"`
}

// MarshalJSON 保证调用总能序列化：模型可能给出空的或不合法的参数，不能因此让整条
// 消息、事件或运行快照无法持久化。空参数写为 {}，不合法的原文包装为 {"INVALID_JSON": "..."}。
func (c ToolCall) MarshalJSON() ([]byte, error) {
	type plain ToolCall
	switch {
	case len(c.Arguments) == 0:
		c.Arguments = json.RawMessage("{}")
	case !json.Valid(c.Arguments):
		raw, err := json.Marshal(map[string]string{"INVALID_JSON": string(c.Arguments)})
		if err != nil {
			return nil, err
		}
		c.Arguments = raw
	}
	return json.Marshal(plain(c))
}

// Message 是一条对话消息。
//
// ProviderMeta 保存厂商不透明字段（如 reasoning_content、thinking signature），
// 回传给同一厂商时原样带回，框架不解释其内容。
type Message struct {
	Role         Role                       `json:"role"`
	Parts        []ContentPart              `json:"parts,omitempty"`
	ToolCalls    []ToolCall                 `json:"tool_calls,omitempty"`
	ToolCallID   string                     `json:"tool_call_id,omitempty"`
	Name         string                     `json:"name,omitempty"`
	ProviderMeta map[string]json.RawMessage `json:"provider_meta,omitempty"`
}

// NewText 构造一条纯文本消息。
func NewText(role Role, text string) Message {
	return Message{Role: role, Parts: []ContentPart{TextPart(text)}}
}

// NewToolResult 构造一条工具结果消息。
func NewToolResult(callID, name, content string) Message {
	return Message{Role: RoleTool, ToolCallID: callID, Name: name, Parts: []ContentPart{TextPart(content)}}
}

// Text 拼接消息中全部文本片段。
func (m Message) Text() string {
	var b strings.Builder
	for _, p := range m.Parts {
		if p.Type == PartText {
			b.WriteString(p.Text)
		}
	}
	return b.String()
}

// Usage 是一次或累计的 Token 用量。
type Usage struct {
	PromptTokens     int `json:"prompt_tokens"`
	CompletionTokens int `json:"completion_tokens"`
	CachedTokens     int `json:"cached_tokens,omitempty"`
	ReasoningTokens  int `json:"reasoning_tokens,omitempty"`
	// Estimated 表示其中至少有一部分是估算值：厂商没有返回用量（如调用中途被取消）时，
	// 按请求与已收到内容的字节数折算。看不到的思考内容无法计入，估算可能偏低。
	Estimated bool `json:"estimated,omitempty"`
}

// Total 返回 Prompt 与 Completion 之和。
func (u Usage) Total() int { return u.PromptTokens + u.CompletionTokens }

// Add 返回两份用量之和；任意一份含估算值时，结果也标记为估算。
func (u Usage) Add(o Usage) Usage {
	return Usage{
		PromptTokens:     u.PromptTokens + o.PromptTokens,
		CompletionTokens: u.CompletionTokens + o.CompletionTokens,
		CachedTokens:     u.CachedTokens + o.CachedTokens,
		ReasoningTokens:  u.ReasoningTokens + o.ReasoningTokens,
		Estimated:        u.Estimated || o.Estimated,
	}
}

// Sub 返回 u 比 o 多出的用量，用于从累计值中扣除已计入的部分。Estimated 沿用 u。
func (u Usage) Sub(o Usage) Usage {
	return Usage{
		PromptTokens:     u.PromptTokens - o.PromptTokens,
		CompletionTokens: u.CompletionTokens - o.CompletionTokens,
		CachedTokens:     u.CachedTokens - o.CachedTokens,
		ReasoningTokens:  u.ReasoningTokens - o.ReasoningTokens,
		Estimated:        u.Estimated,
	}
}
