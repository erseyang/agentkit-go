// Package agenttest 提供零依赖测试替身：MockScriptedLLM 等。
//
// 计划中（M1.5 / M4）：ReplayLLM、Recorder、FakeTranscriber。
package agenttest

import (
	"context"
	"encoding/json"
	"errors"
	"iter"
	"sync"

	"go.qbxhub.com/agentkit-go/domain/conversation"
	"go.qbxhub.com/agentkit-go/port"
)

// ErrScriptExhausted 表示脚本中的回复已用完。
var ErrScriptExhausted = errors.New("agenttest: scripted replies exhausted")

// Reply 是一次脚本化回复。
type Reply struct {
	Text      []string // 按片段逐个推送，模拟流式增量
	Reasoning string
	ToolCalls []conversation.ToolCall
	Usage     conversation.Usage
	Err       error // 非 nil 时直接返回该错误
}

// TextReply 构造纯文本回复。
func TextReply(chunks ...string) Reply { return Reply{Text: chunks} }

// ToolReply 构造工具调用回复。
func ToolReply(calls ...conversation.ToolCall) Reply { return Reply{ToolCalls: calls} }

// Call 构造一次工具调用；args 会被 JSON 序列化（string / []byte 视为原始 JSON）。
func Call(id, name string, args any) conversation.ToolCall {
	var raw json.RawMessage
	switch v := args.(type) {
	case string:
		raw = json.RawMessage(v)
	case []byte:
		raw = json.RawMessage(v)
	default:
		raw, _ = json.Marshal(v)
	}
	return conversation.ToolCall{ID: id, Name: name, Arguments: raw}
}

// MockScriptedLLM 按顺序返回预设回复，并记录收到的请求。并发安全。
type MockScriptedLLM struct {
	Caps port.LLMCapabilities

	mu       sync.Mutex
	replies  []Reply
	requests []port.ChatRequest
}

// NewMockScriptedLLM 创建脚本化模型。
func NewMockScriptedLLM(replies ...Reply) *MockScriptedLLM {
	return &MockScriptedLLM{replies: replies}
}

// Capabilities 实现 port.LLM。
func (m *MockScriptedLLM) Capabilities() port.LLMCapabilities { return m.Caps }

// Requests 返回已收到的请求副本。
func (m *MockScriptedLLM) Requests() []port.ChatRequest {
	m.mu.Lock()
	defer m.mu.Unlock()
	return append([]port.ChatRequest(nil), m.requests...)
}

// Stream 实现 port.LLM。
func (m *MockScriptedLLM) Stream(ctx context.Context, req port.ChatRequest) iter.Seq2[port.ChatChunk, error] {
	return func(yield func(port.ChatChunk, error) bool) {
		m.mu.Lock()
		m.requests = append(m.requests, req)
		if len(m.replies) == 0 {
			m.mu.Unlock()
			yield(port.ChatChunk{}, ErrScriptExhausted)
			return
		}
		r := m.replies[0]
		m.replies = m.replies[1:]
		m.mu.Unlock()

		if r.Err != nil {
			yield(port.ChatChunk{}, r.Err)
			return
		}
		if r.Reasoning != "" && !yield(port.ChatChunk{ReasoningDelta: r.Reasoning}, nil) {
			return
		}
		for _, t := range r.Text {
			if err := ctx.Err(); err != nil {
				yield(port.ChatChunk{}, err)
				return
			}
			if !yield(port.ChatChunk{TextDelta: t}, nil) {
				return
			}
		}
		usage := r.Usage
		finish := "stop"
		if len(r.ToolCalls) > 0 {
			finish = "tool_calls"
		}
		yield(port.ChatChunk{ToolCalls: r.ToolCalls, Usage: &usage, FinishReason: finish}, nil)
	}
}
