// Package port 定义六边形架构的端口（接口）。适配器（adapter / contrib）实现它们，
// 应用层（app）只依赖它们。本包只依赖标准库与 domain。
package port

import (
	"context"
	"encoding/json"
	"iter"

	"go.qbxhub.com/agentkit-go/domain/capability"
	"go.qbxhub.com/agentkit-go/domain/conversation"
)

// ResponseFormat 要求模型按 JSON Schema 输出（原生 json_schema 模式）。
type ResponseFormat struct {
	Name   string          `json:"name"`
	Schema json.RawMessage `json:"schema"`
	Strict bool            `json:"strict"`
}

// ChatRequest 是一次模型调用请求。
type ChatRequest struct {
	Model          string
	Messages       []conversation.Message
	Tools          []capability.ToolSpec
	ResponseFormat *ResponseFormat
	Temperature    *float64
	MaxTokens      int
}

// ChatChunk 是流式响应的一个增量。
//
// 适配器负责把并发 ToolCall 碎片拼接完整，在 ToolCalls 中只给出完整调用
// （通常随最后一个 chunk 一起给出）。
type ChatChunk struct {
	TextDelta      string
	ReasoningDelta string
	ToolCalls      []conversation.ToolCall
	Usage          *conversation.Usage
	FinishReason   string
	ProviderMeta   map[string]json.RawMessage
}

// LLMCapabilities 描述模型能力。
type LLMCapabilities struct {
	NativeJSONSchema bool // 支持 response_format: json_schema
	Vision           bool
	Reasoning        bool
	ContextWindow    int
}

// LLM 是文本（多模态）流式模型端口。
//
// 实现必须保证：消费端中途停止迭代或 ctx 取消时，释放底层连接与全部协程。
type LLM interface {
	Capabilities() LLMCapabilities
	Stream(ctx context.Context, req ChatRequest) iter.Seq2[ChatChunk, error]
}
