package agentkit

import (
	"go.qbxhub.com/agentkit-go/domain/approval"
	"go.qbxhub.com/agentkit-go/domain/capability"
	"go.qbxhub.com/agentkit-go/domain/conversation"
	"go.qbxhub.com/agentkit-go/domain/run"
	"go.qbxhub.com/agentkit-go/port"
)

// 会话与消息。
type (
	Message     = conversation.Message
	ContentPart = conversation.ContentPart
	ToolCall    = conversation.ToolCall
	Usage       = conversation.Usage
	Role        = conversation.Role
)

// 能力。
type (
	Tool         = capability.Tool
	ToolSpec     = capability.ToolSpec
	ToolResponse = capability.ToolResponse
	ActionKind   = capability.ActionKind
	JSONSchemaer = capability.JSONSchemaer
	Skill        = capability.Skill
)

// 运行。
type (
	Budget    = run.Budget
	Principal = run.Principal
	RunStatus = run.Status
	EventType = run.EventType
	// StreamEvent 是推送给调用方的事件。M2 起将由 app/projection 投影并带 schema_version。
	StreamEvent = run.Event
)

// 审批。
type (
	Decision        = approval.Decision
	ApprovalMode    = approval.Mode
	ApprovalPreview = approval.Preview
)

// 端口。
type (
	LLM          = port.LLM
	PolicyEngine = port.PolicyEngine
	Observer     = port.Observer
	Verdict      = port.Verdict
)

const (
	RoleSystem    = conversation.RoleSystem
	RoleUser      = conversation.RoleUser
	RoleAssistant = conversation.RoleAssistant
	RoleTool      = conversation.RoleTool

	ActionRead        = capability.ActionRead
	ActionWrite       = capability.ActionWrite
	ActionDestructive = capability.ActionDestructive

	VerdictAllow           = port.VerdictAllow
	VerdictDeny            = port.VerdictDeny
	VerdictRequireApproval = port.VerdictRequireApproval

	ApprovalAsync = approval.ModeAsync
	ApprovalSync  = approval.ModeSync

	EventRunStarted        = run.EventRunStarted
	EventTextDelta         = run.EventTextDelta
	EventReasoningDelta    = run.EventReasoningDelta
	EventToolCall          = run.EventToolCall
	EventToolResult        = run.EventToolResult
	EventApprovalRequested = run.EventApprovalRequested
	EventStepCompleted     = run.EventStepCompleted
	EventRunCompleted      = run.EventRunCompleted
	EventRunFailed         = run.EventRunFailed
)

// ErrBudgetExceeded 表示调用树共享预算耗尽。
var ErrBudgetExceeded = run.ErrBudgetExceeded
