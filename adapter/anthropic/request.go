package anthropic

import (
	"crypto/sha256"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"strings"

	"go.qbxhub.com/agentkit-go/adapter/internal/llmhttp"
	"go.qbxhub.com/agentkit-go/core/conversation"
	"go.qbxhub.com/agentkit-go/port"
)

type wireRequest struct {
	Model        string            `json:"model"`
	MaxTokens    int               `json:"max_tokens"`
	System       []wireBlock       `json:"system,omitempty"`
	Messages     []wireMessage     `json:"messages"`
	Tools        []wireTool        `json:"tools,omitempty"`
	Stream       bool              `json:"stream"`
	Thinking     *wireThinking     `json:"thinking,omitempty"`
	OutputConfig *wireOutputConfig `json:"output_config,omitempty"`
	CacheControl *wireCache        `json:"cache_control,omitempty"`
	Temperature  *float64          `json:"temperature,omitempty"`
}

type wireThinking struct {
	Type         string            `json:"type"`
	Display      string            `json:"display,omitempty"`
	BudgetTokens int               `json:"budget_tokens,omitempty"`
	BlockBinding *wireBlockBinding `json:"block_binding,omitempty"`
}

type wireBlockBinding struct {
	PrefixMismatchBehavior string `json:"prefix_mismatch_behavior"`
}

type wireOutputConfig struct {
	Effort string      `json:"effort,omitempty"`
	Format *wireFormat `json:"format,omitempty"`
}

type wireFormat struct {
	Type   string          `json:"type"`
	Schema json.RawMessage `json:"schema"`
}

type wireCache struct {
	Type string `json:"type"`
}

type wireTool struct {
	Name        string          `json:"name"`
	Description string          `json:"description,omitempty"`
	InputSchema json.RawMessage `json:"input_schema"`
}

type wireMessage struct {
	Role    string      `json:"role"`
	Content []wireBlock `json:"content"`
}

// wireBlock 是请求中的内容块。thinking 与 signature 用指针，因为空的思考文本也必须原样回传。
type wireBlock struct {
	Type      string          `json:"type"`
	Text      string          `json:"text,omitempty"`
	Source    *wireSource     `json:"source,omitempty"`
	ID        string          `json:"id,omitempty"`
	Name      string          `json:"name,omitempty"`
	Input     json.RawMessage `json:"input,omitempty"`
	ToolUseID string          `json:"tool_use_id,omitempty"`
	Content   []wireBlock     `json:"content,omitempty"`
	Thinking  *string         `json:"thinking,omitempty"`
	Signature *string         `json:"signature,omitempty"`
	Data      string          `json:"data,omitempty"`
}

type wireSource struct {
	Type      string `json:"type"`
	MediaType string `json:"media_type,omitempty"`
	Data      string `json:"data,omitempty"`
	URL       string `json:"url,omitempty"`
}

func (c *Client) buildRequest(req port.ChatRequest, withThinking bool) ([]byte, error) {
	w := wireRequest{Model: req.Model, MaxTokens: req.MaxTokens, Stream: true}
	if w.Model == "" {
		w.Model = c.cfg.Model
	}
	if w.Model == "" {
		return nil, errors.New("model is required")
	}
	if w.MaxTokens <= 0 {
		w.MaxTokens = c.cfg.MaxTokens
	}
	if c.cfg.Version == lastSamplingVersion {
		w.Temperature = req.Temperature
	}
	if t := c.cfg.Thinking; t != nil {
		w.Thinking = &wireThinking{Type: t.Type, Display: t.Display, BudgetTokens: t.BudgetTokens}
	}
	if c.dropBlocks() {
		if w.Thinking == nil {
			w.Thinking = &wireThinking{Type: "adaptive"}
		}
		w.Thinking.BlockBinding = &wireBlockBinding{PrefixMismatchBehavior: "drop_block"}
	}
	if c.cfg.CacheControl {
		w.CacheControl = &wireCache{Type: "ephemeral"}
	}
	if c.cfg.Effort != "" || req.ResponseFormat != nil {
		w.OutputConfig = &wireOutputConfig{Effort: c.cfg.Effort}
		if rf := req.ResponseFormat; rf != nil {
			w.OutputConfig.Format = &wireFormat{Type: "json_schema", Schema: rf.Schema}
		}
	}
	for _, t := range req.Tools {
		schema := t.Parameters
		if len(schema) == 0 {
			schema = json.RawMessage(`{"type":"object","properties":{}}`)
		}
		w.Tools = append(w.Tools, wireTool{Name: t.Name, Description: t.Description, InputSchema: schema})
	}
	var err error
	if w.System, w.Messages, err = toWireMessages(req.Messages, withThinking); err != nil {
		return nil, err
	}
	return json.Marshal(w)
}

// toWireMessages 转换历史消息。系统消息全部提到 system；连续的用户消息与工具结果合并为一条
// user 消息，且工具结果在前（同一步的全部工具结果必须在同一条消息中给出）。
func toWireMessages(msgs []conversation.Message, withThinking bool) (system []wireBlock, out []wireMessage, err error) {
	ids := idMapper{current: map[string]string{}, used: map[string]bool{}}
	var results, content []wireBlock
	flush := func() {
		if len(results)+len(content) > 0 {
			out = append(out, wireMessage{Role: "user", Content: append(results, content...)})
		}
		results, content = nil, nil
	}
	for _, m := range msgs {
		switch m.Role {
		case conversation.RoleSystem:
			if t := m.Text(); t != "" {
				system = append(system, wireBlock{Type: "text", Text: t})
			}
		case conversation.RoleAssistant:
			flush()
			if blocks := assistantBlocks(m, &ids, withThinking); len(blocks) > 0 {
				out = append(out, wireMessage{Role: "assistant", Content: blocks})
			}
		case conversation.RoleTool:
			blocks, err := partBlocks(m.Parts)
			if err != nil {
				return nil, nil, err
			}
			results = append(results, wireBlock{Type: "tool_result", ToolUseID: ids.lookup(m.ToolCallID), Content: blocks})
		default:
			blocks, err := partBlocks(m.Parts)
			if err != nil {
				return nil, nil, err
			}
			content = append(content, blocks...)
		}
	}
	flush()
	return system, out, nil
}

func partBlocks(parts []conversation.ContentPart) ([]wireBlock, error) {
	var out []wireBlock
	for _, p := range parts {
		switch p.Type {
		case conversation.PartText:
			if p.Text != "" { // 接口不接受空文本块
				out = append(out, wireBlock{Type: "text", Text: p.Text})
			}
		case conversation.PartImage:
			img, err := llmhttp.ParseImage(p)
			if err != nil {
				return nil, err
			}
			src := &wireSource{Type: "url", URL: img.URL}
			if img.URL == "" {
				src = &wireSource{Type: "base64", MediaType: img.MIMEType, Data: base64.StdEncoding.EncodeToString(img.Data)}
			}
			out = append(out, wireBlock{Type: "image", Source: src})
		default:
			return nil, fmt.Errorf("unsupported content part type %q", p.Type)
		}
	}
	return out, nil
}

// assistantBlocks 还原助手消息。有思考记录时按原始顺序重建；记录与消息内容对不上
// （历史被裁剪或改写）时放弃思考内容，因为顺序或内容不一致的思考块会被拒绝。
func assistantBlocks(m conversation.Message, ids *idMapper, withThinking bool) []wireBlock {
	text := m.Text()
	calls := make(map[string]wireBlock, len(m.ToolCalls))
	for _, tc := range m.ToolCalls {
		calls[tc.ID] = wireBlock{Type: "tool_use", ID: ids.assign(tc.ID), Name: tc.Name, Input: llmhttp.ObjectArgs(tc.Arguments)}
	}
	if withThinking {
		if blocks, ok := replay(m.ProviderMeta[MetaThinking], text, calls); ok {
			return blocks
		}
	}
	var out []wireBlock
	if strings.TrimSpace(text) != "" {
		out = append(out, wireBlock{Type: "text", Text: text})
	}
	for _, tc := range m.ToolCalls {
		out = append(out, calls[tc.ID])
	}
	return out
}

// idMapper 让工具调用 ID 满足接口要求：只含字母、数字、下划线、连字符，且在整个请求中唯一。
// 会话可能来自其他厂商，其 ID 未必满足。映射只取决于历史内容，因此多次请求之间保持稳定。
type idMapper struct {
	current map[string]string // 原 ID → 最近一次分配的 ID
	used    map[string]bool
}

func (m *idMapper) assign(id string) string {
	base := id
	if !validID(id) {
		sum := sha256.Sum256([]byte(id))
		base = "call_" + hex.EncodeToString(sum[:8])
	}
	got := base
	for i := 2; m.used[got]; i++ {
		got = fmt.Sprintf("%s_%d", base, i)
	}
	m.used[got] = true
	m.current[id] = got
	return got
}

func (m *idMapper) lookup(id string) string {
	if got, ok := m.current[id]; ok {
		return got
	}
	return id // 没有对应调用：原样发送，由服务端报错
}

func validID(id string) bool {
	for _, r := range id {
		if !(r >= 'a' && r <= 'z' || r >= 'A' && r <= 'Z' || r >= '0' && r <= '9' || r == '_' || r == '-') {
			return false
		}
	}
	return id != ""
}
