package agenttest

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"iter"
	"math/rand/v2"
	"os"
	"sync"

	"go.qbxhub.com/agentkit-go/core/conversation"
	"go.qbxhub.com/agentkit-go/port"
)

// CassetteVersion 是录制文件格式版本。
const CassetteVersion = 1

// Cassette 是一组录制下来的模型交互，可保存为 JSON 并在测试中回放。
type Cassette struct {
	Version      int           `json:"version"`
	Interactions []Interaction `json:"interactions"`
}

// Interaction 是一次模型调用：请求摘要与完整的流式响应。
type Interaction struct {
	Request RecordedRequest  `json:"request"`
	Chunks  []port.ChatChunk `json:"chunks,omitempty"`
	Error   string           `json:"error,omitempty"`
}

// RecordedRequest 是请求的可回放摘要（工具只记名称）。
type RecordedRequest struct {
	Model    string                 `json:"model,omitempty"`
	Messages []conversation.Message `json:"messages"`
	Tools    []string               `json:"tools,omitempty"`
}

// LoadCassette 读取录制文件。
func LoadCassette(path string) (*Cassette, error) {
	b, err := os.ReadFile(path)
	if err != nil {
		return nil, err
	}
	var c Cassette
	if err := json.Unmarshal(b, &c); err != nil {
		return nil, fmt.Errorf("agenttest: parse cassette %s: %w", path, err)
	}
	if c.Version != CassetteVersion {
		return nil, fmt.Errorf("agenttest: unsupported cassette version %d", c.Version)
	}
	return &c, nil
}

// Save 把录制内容写入文件（带缩进，便于审阅与 diff）。
func (c *Cassette) Save(path string) error {
	c.Version = CassetteVersion
	b, err := json.MarshalIndent(c, "", "  ")
	if err != nil {
		return err
	}
	return os.WriteFile(path, append(b, '\n'), 0o644)
}

// Recorder 包装真实模型，按采样率把交互记录到 Cassette。
//
// Redact 在保存前作用于请求中的每段文本（用户输入、工具结果等），用于脱敏；
// 响应保持原样以保证回放行为一致。
type Recorder struct {
	LLM port.LLM
	// SampleRate 是采样比例，<= 0 或 >= 1 表示全部记录。
	SampleRate float64
	// Redact 可选：对请求文本脱敏。
	Redact func(text string) string

	mu       sync.Mutex
	cassette Cassette
}

var _ port.LLM = (*Recorder)(nil)

// Capabilities 实现 port.LLM。
func (r *Recorder) Capabilities() port.LLMCapabilities { return r.LLM.Capabilities() }

// Stream 实现 port.LLM：透传真实响应，结束后记录。
func (r *Recorder) Stream(ctx context.Context, req port.ChatRequest) iter.Seq2[port.ChatChunk, error] {
	return func(yield func(port.ChatChunk, error) bool) {
		sampled := r.SampleRate <= 0 || r.SampleRate >= 1 || rand.Float64() < r.SampleRate
		it := Interaction{Request: r.record(req)}
		complete := true
		for ch, err := range r.LLM.Stream(ctx, req) {
			if err != nil {
				it.Error = err.Error()
				yield(ch, err)
				break
			}
			it.Chunks = append(it.Chunks, ch)
			if !yield(ch, nil) {
				complete = false
				break
			}
		}
		// 消费端中途放弃的交互不完整，不记录。
		if sampled && complete {
			r.mu.Lock()
			r.cassette.Interactions = append(r.cassette.Interactions, it)
			r.mu.Unlock()
		}
	}
}

func (r *Recorder) record(req port.ChatRequest) RecordedRequest {
	rr := RecordedRequest{Model: req.Model}
	for _, t := range req.Tools {
		rr.Tools = append(rr.Tools, t.Name)
	}
	for _, m := range req.Messages {
		if r.Redact != nil {
			parts := make([]conversation.ContentPart, len(m.Parts))
			for i, p := range m.Parts {
				if p.Type == conversation.PartText {
					p.Text = r.Redact(p.Text)
				}
				p.Data = nil // 媒体原始数据不入录制文件
				parts[i] = p
			}
			m.Parts = parts
		}
		rr.Messages = append(rr.Messages, m)
	}
	return rr
}

// Cassette 返回目前录制内容的副本。
func (r *Recorder) Cassette() *Cassette {
	r.mu.Lock()
	defer r.mu.Unlock()
	c := Cassette{Version: CassetteVersion, Interactions: append([]Interaction(nil), r.cassette.Interactions...)}
	return &c
}

// ErrReplayMismatch 表示回放时请求与录制不一致（Strict 模式）。
var ErrReplayMismatch = errors.New("agenttest: request does not match the recording")

// ReplayLLM 按顺序回放 Cassette 中的交互，无需网络与密钥。
type ReplayLLM struct {
	Caps port.LLMCapabilities
	// Strict 为 true 时校验每次请求的模型、工具列表与最后一条消息文本与录制一致。
	Strict bool

	mu       sync.Mutex
	items    []Interaction
	requests []port.ChatRequest
}

var _ port.LLM = (*ReplayLLM)(nil)

// NewReplayLLM 从录制内容创建回放模型。
func NewReplayLLM(c *Cassette) *ReplayLLM {
	return &ReplayLLM{items: append([]Interaction(nil), c.Interactions...)}
}

// Capabilities 实现 port.LLM。
func (m *ReplayLLM) Capabilities() port.LLMCapabilities { return m.Caps }

// Requests 返回已收到的请求。
func (m *ReplayLLM) Requests() []port.ChatRequest {
	m.mu.Lock()
	defer m.mu.Unlock()
	return append([]port.ChatRequest(nil), m.requests...)
}

// Remaining 返回尚未回放的交互数。
func (m *ReplayLLM) Remaining() int {
	m.mu.Lock()
	defer m.mu.Unlock()
	return len(m.items)
}

// Stream 实现 port.LLM。
func (m *ReplayLLM) Stream(ctx context.Context, req port.ChatRequest) iter.Seq2[port.ChatChunk, error] {
	return func(yield func(port.ChatChunk, error) bool) {
		m.mu.Lock()
		m.requests = append(m.requests, req)
		if len(m.items) == 0 {
			m.mu.Unlock()
			yield(port.ChatChunk{}, ErrScriptExhausted)
			return
		}
		it := m.items[0]
		m.items = m.items[1:]
		m.mu.Unlock()

		if m.Strict {
			if err := match(it.Request, req); err != nil {
				yield(port.ChatChunk{}, err)
				return
			}
		}
		for _, ch := range it.Chunks {
			if err := ctx.Err(); err != nil {
				yield(port.ChatChunk{}, err)
				return
			}
			if !yield(ch, nil) {
				return
			}
		}
		if it.Error != "" {
			yield(port.ChatChunk{}, errors.New(it.Error))
		}
	}
}

func match(rec RecordedRequest, req port.ChatRequest) error {
	if rec.Model != req.Model {
		return fmt.Errorf("%w: model %q, recorded %q", ErrReplayMismatch, req.Model, rec.Model)
	}
	var tools []string
	for _, t := range req.Tools {
		tools = append(tools, t.Name)
	}
	if fmt.Sprint(tools) != fmt.Sprint(rec.Tools) {
		return fmt.Errorf("%w: tools %v, recorded %v", ErrReplayMismatch, tools, rec.Tools)
	}
	if len(req.Messages) != len(rec.Messages) {
		return fmt.Errorf("%w: %d messages, recorded %d", ErrReplayMismatch, len(req.Messages), len(rec.Messages))
	}
	if n := len(req.Messages); n > 0 {
		got, want := req.Messages[n-1], rec.Messages[n-1]
		if got.Role != want.Role || got.ToolCallID != want.ToolCallID {
			return fmt.Errorf("%w: last message %s/%s, recorded %s/%s", ErrReplayMismatch, got.Role, got.ToolCallID, want.Role, want.ToolCallID)
		}
	}
	return nil
}
