// Package port 定义六边形架构的端口（接口）。适配器（adapter / contrib）实现它们，
// 应用层（app）只依赖它们。本包只依赖标准库与 core。
package port

import (
	"context"
	"encoding/json"
	"iter"

	"go.qbxhub.com/agentkit-go/core/capability"
	"go.qbxhub.com/agentkit-go/core/conversation"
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

// ChatChunk.FinishReason 的统一取值。适配器把厂商的结束原因映射到这些值，
// 没有对应项时保留厂商原文。
const (
	FinishStop          = "stop"           // 正常结束
	FinishToolCalls     = "tool_calls"     // 等待工具结果
	FinishLength        = "length"         // 达到输出上限，内容被截断
	FinishContentFilter = "content_filter" // 模型拒绝回答或被安全策略拦截
)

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
// 实现必须保证：
//
//   - 消费端中途停止迭代或 ctx 取消时，释放底层连接与全部协程；
//   - 失败时返回 *ProviderError，并如实设置 Partial；
//   - 厂商要求回传的字段放入 ProviderMeta，键名带厂商前缀；忽略不认识的键
//     （同一会话可能切换过厂商），不得因此报错。
//
// 可用 agenttest.LLMContract 校验以上约定。
type LLM interface {
	Capabilities() LLMCapabilities
	Stream(ctx context.Context, req ChatRequest) iter.Seq2[ChatChunk, error]
}
