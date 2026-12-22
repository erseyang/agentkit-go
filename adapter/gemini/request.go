package gemini

import (
	"encoding/json"
	"errors"
	"fmt"
	"mime"
	"net/url"
	"path"
	"strings"

	"go.qbxhub.com/agentkit-go/adapter/internal/llmhttp"
	"go.qbxhub.com/agentkit-go/core/conversation"
	"go.qbxhub.com/agentkit-go/port"
)

type wireRequest struct {
	SystemInstruction *wireContent          `json:"systemInstruction,omitempty"`
	Contents          []wireContent         `json:"contents"`
	Tools             []wireTools           `json:"tools,omitempty"`
	GenerationConfig  *wireGenerationConfig `json:"generationConfig,omitempty"`
}

type wireContent struct {
	Role  string     `json:"role,omitempty"` // user 或 model
	Parts []wirePart `json:"parts"`
}

// wirePart 同时用于请求与响应。Text 用指针，因为带签名的空文本也必须原样回传。
type wirePart struct {
	Text             *string           `json:"text,omitempty"`
	Thought          bool              `json:"thought,omitempty"`
	ThoughtSignature string            `json:"thoughtSignature,omitempty"`
	InlineData       *wireBlob         `json:"inlineData,omitempty"`
	FileData         *wireFile         `json:"fileData,omitempty"`
	FunctionCall     *wireFunctionCall `json:"functionCall,omitempty"`
	FunctionResponse *wireFunctionResp `json:"functionResponse,omitempty"`
}

type wireBlob struct {
	MIMEType string `json:"mimeType"`
	Data     []byte `json:"data"` // encoding/json 按 base64 编码
}

type wireFile struct {
	MIMEType string `json:"mimeType,omitempty"`
	FileURI  string `json:"fileUri"`
}

type wireFunctionCall struct {
	ID   string          `json:"id,omitempty"`
	Name string          `json:"name"`
	Args json.RawMessage `json:"args,omitempty"`
}

type wireFunctionResp struct {
	ID       string          `json:"id,omitempty"`
	Name     string          `json:"name"`
	Response json.RawMessage `json:"response"`
}

type wireTools struct {
	FunctionDeclarations []wireFunction `json:"functionDeclarations"`
}

type wireFunction struct {
	Name        string          `json:"name"`
	Description string          `json:"description"`
	Parameters  json.RawMessage `json:"parametersJsonSchema,omitempty"`
}

type wireGenerationConfig struct {
	Temperature     *float64            `json:"temperature,omitempty"`
	MaxOutputTokens int                 `json:"maxOutputTokens,omitempty"`
	ThinkingConfig  *Thinking           `json:"thinkingConfig,omitempty"`
	ResponseFormat  *wireResponseFormat `json:"responseFormat,omitempty"`
}

type wireResponseFormat struct {
	Text struct {
		MIMEType string          `json:"mimeType"`
		Schema   json.RawMessage `json:"schema"`
	} `json:"text"`
}

func (c *Client) buildRequest(req port.ChatRequest) (model string, body []byte, err error) {
	if model = req.Model; model == "" {
		model = c.cfg.Model
	}
	if model = modelID(model); model == "" {
		return "", nil, errors.New("model is required")
	}
	gc := &wireGenerationConfig{Temperature: req.Temperature, MaxOutputTokens: req.MaxTokens, ThinkingConfig: c.cfg.Thinking}
	if rf := req.ResponseFormat; rf != nil {
		gc.ResponseFormat = &wireResponseFormat{}
		gc.ResponseFormat.Text.MIMEType = "APPLICATION_JSON"
		gc.ResponseFormat.Text.Schema = rf.Schema
	}
	w := wireRequest{}
	if *gc != (wireGenerationConfig{}) {
		w.GenerationConfig = gc
	}
	if len(req.Tools) > 0 {
		var fs []wireFunction
		for _, t := range req.Tools {
			fs = append(fs, wireFunction{Name: t.Name, Description: t.Description, Parameters: t.Parameters})
		}
		w.Tools = []wireTools{{FunctionDeclarations: fs}}
	}
	if w.SystemInstruction, w.Contents, err = toWireContents(req.Messages, needsSignature(model)); err != nil {
		return "", nil, err
	}
	body, err = json.Marshal(w)
	return model, body, err
}

// needsSignature：Gemini 3 及以上会校验当前轮函数调用的思考签名，更早的模型不校验。
func needsSignature(model string) bool {
	return !strings.HasPrefix(model, "gemini-1") && !strings.HasPrefix(model, "gemini-2")
}

// toWireContents 转换历史消息。系统消息全部提到 systemInstruction；同一步的工具结果合并为一条
// 紧跟调用的 user 内容（接口不接受调用与结果交错）。
func toWireContents(msgs []conversation.Message, signed bool) (system *wireContent, out []wireContent, err error) {
	calls := map[string]wireFunctionCall{} // 本框架的调用 ID → 发送过的调用
	prev := conversation.Role("")
	for _, m := range msgs {
		switch m.Role {
		case conversation.RoleSystem:
			if t := m.Text(); t != "" {
				if system == nil {
					system = &wireContent{}
				}
				system.Parts = append(system.Parts, wirePart{Text: &t})
			}
			continue
		case conversation.RoleAssistant:
			if parts := assistantParts(m, calls, signed); len(parts) > 0 {
				out = append(out, wireContent{Role: "model", Parts: parts})
			}
		case conversation.RoleTool:
			part, err := toolResultPart(m, calls)
			if err != nil {
				return nil, nil, err
			}
			if prev == conversation.RoleTool {
				last := &out[len(out)-1]
				last.Parts = append(last.Parts, part)
			} else {
				out = append(out, wireContent{Role: "user", Parts: []wirePart{part}})
			}
		default:
			parts, err := userParts(m.Parts)
			if err != nil {
				return nil, nil, err
			}
			if len(parts) == 0 {
				continue
			}
			out = append(out, wireContent{Role: "user", Parts: parts})
		}
		prev = m.Role
	}
	return system, out, nil
}

func userParts(in []conversation.ContentPart) ([]wirePart, error) {
	var out []wirePart
	for _, p := range in {
		switch p.Type {
		case conversation.PartText:
			if p.Text != "" {
				out = append(out, wirePart{Text: &p.Text})
			}
		case conversation.PartImage:
			img, err := llmhttp.ParseImage(p)
			if err != nil {
				return nil, err
			}
			if img.URL == "" {
				out = append(out, wirePart{InlineData: &wireBlob{MIMEType: img.MIMEType, Data: img.Data}})
				continue
			}
			if img.MIMEType == "" {
				img.MIMEType = mimeFromURL(img.URL)
			}
			out = append(out, wirePart{FileData: &wireFile{MIMEType: img.MIMEType, FileURI: img.URL}})
		default:
			return nil, fmt.Errorf("unsupported content part type %q", p.Type)
		}
	}
	return out, nil
}

// mimeFromURL 按扩展名推断图片类型，无法推断时返回空，由服务端判断。
func mimeFromURL(raw string) string {
	u, err := url.Parse(raw)
	if err != nil {
		return ""
	}
	if t := mime.TypeByExtension(strings.ToLower(path.Ext(u.Path))); strings.HasPrefix(t, "image/") {
		return t
	}
	return ""
}

func toolResultPart(m conversation.Message, calls map[string]wireFunctionCall) (wirePart, error) {
	for _, p := range m.Parts {
		if p.Type != conversation.PartText {
			return wirePart{}, fmt.Errorf("unsupported content part type %q in tool result", p.Type)
		}
	}
	call := calls[m.ToolCallID]
	name := m.Name
	if name == "" {
		name = call.Name
	}
	return wirePart{FunctionResponse: &wireFunctionResp{ID: call.ID, Name: name, Response: objectResponse(m.Text())}}, nil
}

// objectResponse：接口要求结果是 JSON 对象，非对象内容放入 output 字段。
func objectResponse(s string) json.RawMessage {
	if t := strings.TrimSpace(s); strings.HasPrefix(t, "{") && json.Valid([]byte(t)) {
		return json.RawMessage(t)
	}
	b, _ := json.Marshal(map[string]string{"output": s})
	return b
}
