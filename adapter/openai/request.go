package openai

import (
	"encoding/base64"
	"encoding/json"
	"fmt"
	"strings"

	"go.qbxhub.com/agentkit-go/domain/conversation"
	"go.qbxhub.com/agentkit-go/port"
)

type wireRequest struct {
	Model          string              `json:"model"`
	Messages       []wireMessage       `json:"messages"`
	Tools          []wireTool          `json:"tools,omitempty"`
	Stream         bool                `json:"stream"`
	StreamOptions  *wireStreamOptions  `json:"stream_options,omitempty"`
	ResponseFormat *wireResponseFormat `json:"response_format,omitempty"`
	Temperature    *float64            `json:"temperature,omitempty"`
	MaxTokens      int                 `json:"max_tokens,omitempty"`
}

type wireStreamOptions struct {
	IncludeUsage bool `json:"include_usage"`
}

type wireResponseFormat struct {
	Type       string `json:"type"`
	JSONSchema struct {
		Name   string          `json:"name"`
		Schema json.RawMessage `json:"schema"`
		Strict bool            `json:"strict"`
	} `json:"json_schema"`
}

type wireTool struct {
	Type     string `json:"type"`
	Function struct {
		Name        string          `json:"name"`
		Description string          `json:"description,omitempty"`
		Parameters  json.RawMessage `json:"parameters"`
	} `json:"function"`
}

type wireMessage struct {
	Role             string         `json:"role"`
	Content          any            `json:"content,omitempty"` // string 或 []wirePart
	Name             string         `json:"name,omitempty"`
	ToolCalls        []wireToolCall `json:"tool_calls,omitempty"`
	ToolCallID       string         `json:"tool_call_id,omitempty"`
	ReasoningContent string         `json:"reasoning_content,omitempty"`
}

type wirePart struct {
	Type       string         `json:"type"`
	Text       string         `json:"text,omitempty"`
	ImageURL   *wireImageURL  `json:"image_url,omitempty"`
	InputAudio *wireAudioData `json:"input_audio,omitempty"`
}

type wireImageURL struct {
	URL string `json:"url"`
}

type wireAudioData struct {
	Data   string `json:"data"`
	Format string `json:"format"`
}

func (c *Client) buildRequest(req port.ChatRequest) ([]byte, error) {
	model := req.Model
	if model == "" {
		model = c.cfg.Model
	}
	if model == "" {
		return nil, fmt.Errorf("openai: model is required")
	}
	w := wireRequest{
		Model:       model,
		Stream:      true,
		Temperature: req.Temperature,
		MaxTokens:   req.MaxTokens,
	}
	if !c.cfg.DisableStreamUsage {
		w.StreamOptions = &wireStreamOptions{IncludeUsage: true}
	}
	for _, m := range req.Messages {
		wm, err := c.toWireMessage(m)
		if err != nil {
			return nil, err
		}
		w.Messages = append(w.Messages, wm)
	}
	for _, t := range req.Tools {
		var wt wireTool
		wt.Type = "function"
		wt.Function.Name = t.Name
		wt.Function.Description = t.Description
		wt.Function.Parameters = t.Parameters
		if len(wt.Function.Parameters) == 0 {
			wt.Function.Parameters = json.RawMessage(`{"type":"object","properties":{}}`)
		}
		w.Tools = append(w.Tools, wt)
	}
	if rf := req.ResponseFormat; rf != nil {
		f := &wireResponseFormat{Type: "json_schema"}
		f.JSONSchema.Name = rf.Name
		f.JSONSchema.Schema = rf.Schema
		f.JSONSchema.Strict = rf.Strict
		w.ResponseFormat = f
	}
	return json.Marshal(w)
}

func (c *Client) toWireMessage(m conversation.Message) (wireMessage, error) {
	wm := wireMessage{Role: string(m.Role), Name: m.Name, ToolCallID: m.ToolCallID}
	content, err := toWireContent(m)
	if err != nil {
		return wm, err
	}
	wm.Content = content
	for _, tc := range m.ToolCalls {
		var w wireToolCall
		w.ID = tc.ID
		w.Type = "function"
		w.Function.Name = tc.Name
		w.Function.Arguments = string(tc.Arguments)
		wm.ToolCalls = append(wm.ToolCalls, w)
	}
	if m.Role == conversation.RoleTool {
		wm.Name = "" // OpenAI 的 tool 消息不接受 name
	}
	if c.cfg.SendReasoningBack && m.Role == conversation.RoleAssistant {
		if raw, ok := m.ProviderMeta[MetaReasoningContent]; ok {
			_ = json.Unmarshal(raw, &wm.ReasoningContent)
		}
	}
	// 没有任何内容的非助手消息仍需带 content 字段。
	if wm.Content == nil && len(wm.ToolCalls) == 0 {
		wm.Content = ""
	}
	return wm, nil
}

// toWireContent：纯文本消息用 string（兼容性最好），含多模态时用 parts 数组。
func toWireContent(m conversation.Message) (any, error) {
	if len(m.Parts) == 0 {
		return nil, nil
	}
	allText := true
	for _, p := range m.Parts {
		if p.Type != conversation.PartText {
			allText = false
		}
	}
	if allText {
		return m.Text(), nil
	}
	parts := make([]wirePart, 0, len(m.Parts))
	for _, p := range m.Parts {
		switch p.Type {
		case conversation.PartText:
			parts = append(parts, wirePart{Type: "text", Text: p.Text})
		case conversation.PartImage:
			url := p.URL
			if url == "" {
				if len(p.Data) == 0 {
					return nil, fmt.Errorf("openai: image part has neither URL nor Data")
				}
				mime := p.MIMEType
				if mime == "" {
					mime = "image/png"
				}
				url = "data:" + mime + ";base64," + base64.StdEncoding.EncodeToString(p.Data)
			}
			parts = append(parts, wirePart{Type: "image_url", ImageURL: &wireImageURL{URL: url}})
		case conversation.PartAudio:
			if len(p.Data) == 0 {
				return nil, fmt.Errorf("openai: audio part requires inline Data")
			}
			format := strings.TrimPrefix(p.MIMEType, "audio/")
			if format == "" {
				format = "wav"
			}
			parts = append(parts, wirePart{Type: "input_audio", InputAudio: &wireAudioData{
				Data: base64.StdEncoding.EncodeToString(p.Data), Format: format,
			}})
		default:
			return nil, fmt.Errorf("openai: unsupported content part type %q", p.Type)
		}
	}
	return parts, nil
}
