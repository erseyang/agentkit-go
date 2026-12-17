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

	EventApprovalDecided EventType = "approval_decided"
	EventRunWaiting      EventType = "run_waiting"
	EventRunResumed      EventType = "run_resumed"
	EventRunCancelled    EventType = "run_cancelled"
	EventRunExpired      EventType = "run_expired"
)

// Ends 报告该事件是否结束一段事件流（终态或挂起）。
// 挂起的运行恢复后会在同一 RunID 下继续追加事件。
func (t EventType) Ends() bool {
	switch t {
	case EventRunCompleted, EventRunFailed, EventRunWaiting, EventRunCancelled, EventRunExpired:
		return true
	}
	return false
}

// 常见失败原因代码，写入 Event.Code，便于断线续读方还原错误类型。
const (
	CodeBudgetExceeded  = "budget_exceeded"
	CodeCanceled        = "canceled"
	CodeTimeout         = "timeout"
	CodeSessionConflict = "session_conflict"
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
	// ApprovalMode 是 approval_requested 的审批模式（sync / async）。
	ApprovalMode string `json:"approval_mode,omitempty"`
	// ApprovalIDs 是 run_waiting 时恢复前必须决策的审批单。
	ApprovalIDs []string `json:"approval_ids,omitempty"`
	// Approver 是 approval_decided 等事件中的审批人。
	Approver string                `json:"approver,omitempty"`
	Message  *conversation.Message `json:"message,omitempty"`
	Usage    *conversation.Usage   `json:"usage,omitempty"`
	Error    string                `json:"error,omitempty"`
	Code     string                `json:"code,omitempty"`
	// SchemaVersion 是事件结构版本，前端可据此兼容演进。
	SchemaVersion int `json:"schema_version,omitempty"`
}

// SchemaVersion 是当前事件结构版本。
const SchemaVersion = 1
