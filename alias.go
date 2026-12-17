package agentkit

import (
	"go.qbxhub.com/agentkit-go/app/engine"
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
	// RunRecord 是持久化的运行实体（状态、版本、挂起快照）。
	RunRecord = run.Run
	// StreamEvent 是推送给调用方的事件。
	StreamEvent = run.Event
)

// 审批。
type (
	Approval         = approval.Approval
	ApprovalStatus   = approval.Status
	Decision         = approval.Decision
	ApprovalMode     = approval.Mode
	ApprovalPreview  = approval.Preview
	BeforeResumeInfo = engine.BeforeResumeInfo
)

// 端口。
type (
	LLM                 = port.LLM
	PolicyEngine        = port.PolicyEngine
	Observer            = port.Observer
	Verdict             = port.Verdict
	EventSink           = port.EventSink
	AuditLogger         = port.AuditLogger
	AuditEntry          = port.AuditEntry
	Redactor            = port.Redactor
	PrincipalCodec      = port.PrincipalCodec
	AdmissionController = port.AdmissionController
	RunRepository       = run.RunRepository
	ApprovalRepository  = approval.ApprovalRepository
	SessionRepository   = conversation.SessionRepository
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

	ApprovalPending  = approval.StatusPending
	ApprovalApproved = approval.StatusApproved
	ApprovalRejected = approval.StatusRejected
	ApprovalExpired  = approval.StatusExpired

	RunRunning          = run.StatusRunning
	RunPartiallyWaiting = run.StatusPartiallyWaiting
	RunWaiting          = run.StatusWaiting
	RunCompleted        = run.StatusCompleted
	RunFailed           = run.StatusFailed
	RunExpired          = run.StatusExpired
	RunCancelled        = run.StatusCancelled

	EventRunStarted        = run.EventRunStarted
	EventTextDelta         = run.EventTextDelta
	EventReasoningDelta    = run.EventReasoningDelta
	EventToolCall          = run.EventToolCall
	EventToolResult        = run.EventToolResult
	EventApprovalRequested = run.EventApprovalRequested
	EventStepCompleted     = run.EventStepCompleted
	EventRunCompleted      = run.EventRunCompleted
	EventRunFailed         = run.EventRunFailed
	EventApprovalDecided   = run.EventApprovalDecided
	EventRunWaiting        = run.EventRunWaiting
	EventRunResumed        = run.EventRunResumed
	EventRunCancelled      = run.EventRunCancelled
	EventRunExpired        = run.EventRunExpired
	EventHeartbeat         = run.EventHeartbeat
)

var (
	// ErrBudgetExceeded 表示调用树共享预算耗尽。
	ErrBudgetExceeded = run.ErrBudgetExceeded
	// ErrRunNotFound 表示运行不存在。
	ErrRunNotFound = run.ErrNotFound
	// ErrRunNotWaiting 表示运行不在挂起状态，无法恢复。
	ErrRunNotWaiting = engine.ErrRunNotWaiting
	// ErrApprovalsPending 表示运行等待的审批尚未全部决策。
	ErrApprovalsPending = engine.ErrApprovalsPending
	// ErrRunExpired 表示运行等待的审批全部过期。
	ErrRunExpired = engine.ErrRunExpired
	// ErrResumeConflict 表示运行已被其他实例抢先恢复。
	ErrResumeConflict = engine.ErrResumeConflict
	// ErrSessionWaiting 表示会话上有挂起等待审批的运行。
	ErrSessionWaiting = engine.ErrSessionWaiting
	// ErrSessionConflict 表示会话被并发写入（乐观锁冲突）。
	ErrSessionConflict = conversation.ErrVersionConflict
	// ErrRunFinished 表示运行已结束。
	ErrRunFinished = engine.ErrRunFinished
	// ErrInvalidModifiedArgs 表示审批人修改的参数不符合工具 Schema。
	ErrInvalidModifiedArgs = engine.ErrInvalidModifiedArgs
	// ErrApprovalNotFound 表示审批单不存在。
	ErrApprovalNotFound = approval.ErrNotFound
	// ErrApprovalExpired 表示审批单已过期。
	ErrApprovalExpired = approval.ErrExpired
	// ErrAlreadyDecided 表示审批单已决策过。
	ErrAlreadyDecided = approval.ErrAlreadyDecided
)
