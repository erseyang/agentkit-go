package run

import (
	"time"

	"go.qbxhub.com/agentkit-go/domain/conversation"
)

// EventType 是领域事件类型。
type EventType string

const (
	EventRunStarted        EventType = "run_started"
	EventTextDelta         EventType = "text_delta"
	EventReasoningDelta    EventType = "reasoning_delta"
	EventToolCall          EventType = "tool_call"
	EventToolResult        EventType = "tool_result"
	EventApprovalRequested EventType = "approval_requested"
	EventStepCompleted     EventType = "step_completed"
	EventRunCompleted      EventType = "run_completed"
	EventRunFailed         EventType = "run_failed"
	EventHeartbeat         EventType = "heartbeat"
)

// ToolResult 是一次工具调用的结果摘要。
type ToolResult struct {
	ToolCallID string `json:"tool_call_id"`
	Name       string `json:"name"`
	Content    string `json:"content"`
	IsError    bool   `json:"is_error,omitempty"`
	Untrusted  bool   `json:"untrusted,omitempty"`
}

// Event 是 Run 产生的领域事件，带单调递增序号 Seq。
//
// 推送给调用方的 StreamEvent 与 Observer 观测都基于同一份领域事件，
// 保证各方看到的数据一致。
type Event struct {
	Seq        uint64                 `json:"seq"`
	RunID      string                 `json:"run_id"`
	Agent      string                 `json:"agent"`
	Type       EventType              `json:"type"`
	Time       time.Time              `json:"time"`
	Step       int                    `json:"step,omitempty"`
	Delta      string                 `json:"delta,omitempty"`
	ToolCall   *conversation.ToolCall `json:"tool_call,omitempty"`
	ToolResult *ToolResult            `json:"tool_result,omitempty"`
	ApprovalID string                 `json:"approval_id,omitempty"`
	Message    *conversation.Message  `json:"message,omitempty"`
	Usage      *conversation.Usage    `json:"usage,omitempty"`
	Error      string                 `json:"error,omitempty"`
}
