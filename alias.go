package agentkit

import (
	"go.qbxhub.com/agentkit-go/app/contextmgr"
	"go.qbxhub.com/agentkit-go/app/engine"
	"go.qbxhub.com/agentkit-go/app/rag"
	"go.qbxhub.com/agentkit-go/app/runner"
	"go.qbxhub.com/agentkit-go/core/approval"
	"go.qbxhub.com/agentkit-go/core/capability"
	"go.qbxhub.com/agentkit-go/core/conversation"
	"go.qbxhub.com/agentkit-go/core/knowledge"
	"go.qbxhub.com/agentkit-go/core/run"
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
	// Reference 是工具结果附带的引用（ToolResponse.References）。
	Reference    = capability.Reference
	ActionKind   = capability.ActionKind
	JSONSchemaer = capability.JSONSchemaer
	// CallInfo 是工具调用的上下文信息（运行 ID、调用 ID、审批人）。
	CallInfo = capability.CallInfo
	Skill    = capability.Skill
	// SkillProvider 是 Skill 的来源（embed.FS、配置中心等）。
	SkillProvider = capability.SkillProvider
	// FSSkillProvider 从文件系统（通常是 embed.FS）读取 SKILL.md。
	FSSkillProvider = capability.FSSkillProvider
	// MemorySkillProvider 是可热更新、保留历史版本的 Skill 提供方。
	MemorySkillProvider = capability.MemorySkillProvider
)

// 知识检索（RAG）。
type (
	// KnowledgeConfig 是检索增强配置（检索器、模式、TopK、按发起人过滤）。
	KnowledgeConfig = runner.KnowledgeConfig
	RetrievalMode   = runner.RetrievalMode
	// Document / Chunk 是知识文档与检索片段。
	Document = knowledge.Document
	Chunk    = knowledge.Chunk
	// KnowledgeQuery 是一次检索请求。
	KnowledgeQuery = knowledge.Query
	// Retriever 是检索端口；VectorStore 是向量存储（pgvector、Qdrant 等见 contrib）。
	Retriever   = knowledge.Retriever
	VectorStore = knowledge.VectorStore
	// Splitter 按段落 / 句子边界切分文档。
	Splitter = knowledge.Splitter
	// Embedder 是文本向量化端口（adapter/openai、adapter/gemini 提供实现）。
	Embedder  = port.Embedder
	EmbedKind = port.EmbedKind
	// VectorRetriever 用 Embedder + VectorStore 实现 Retriever；Indexer 负责切分、向量化与入库。
	VectorRetriever = rag.VectorRetriever
	Indexer         = rag.Indexer
	// Retrieval 是 knowledge_retrieved 事件的检索详情。
	Retrieval    = run.Retrieval
	RetrievedRef = run.RetrievedRef
)

// 上下文。
type (
	// ContextConfig 是上下文压缩（水位、回差、摘要模型）与工具输出截断配置。
	ContextConfig = contextmgr.Config
	// Compaction 是 context_compacted 事件的压缩详情。
	Compaction = run.Compaction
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
	// ModelCall 是 model_call 事件中单次模型调用的用量。
	ModelCall = run.ModelCall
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
	LLM = port.LLM
	// ProviderError 是各模型适配器返回的统一错误，用 errors.As 取出；
	// ErrorKind 是其类别，可直接用于 errors.Is。
	ProviderError       = port.ProviderError
	ErrorKind           = port.ErrorKind
	PolicyEngine        = port.PolicyEngine
	Observer            = port.Observer
	Verdict             = port.Verdict
	EventSink           = run.EventSink
	FencedEventSink     = run.FencedEventSink
	AuditLogger         = port.AuditLogger
	AuditEntry          = port.AuditEntry
	Redactor            = port.Redactor
	PrincipalCodec      = port.PrincipalCodec
	AdmissionController = port.AdmissionController
	RunRepository       = run.Repository
	LeaseRepository     = run.LeaseRepository
	ApprovalRepository  = approval.Repository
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

	ErrorAuth          = port.ErrorAuth
	ErrorRateLimited   = port.ErrorRateLimited
	ErrorBadRequest    = port.ErrorBadRequest
	ErrorNotFound      = port.ErrorNotFound
	ErrorContextLength = port.ErrorContextLength
	ErrorServer        = port.ErrorServer
	ErrorTimeout       = port.ErrorTimeout
	ErrorNetwork       = port.ErrorNetwork
	ErrorCanceled      = port.ErrorCanceled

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
	EventContextCompacted  = run.EventContextCompacted
	// EventModelCall 在每次模型调用结束时发出，带该次用量（含失败、取消与摘要调用）。
	EventModelCall = run.EventModelCall

	PurposeInference = run.PurposeInference
	PurposeSummary   = run.PurposeSummary
	// EventKnowledgeRetrieved 是知识检索事件（命中的文档与相关度，用于展示引用）。
	EventKnowledgeRetrieved = run.EventKnowledgeRetrieved
	// EventReferencesAdded 是工具附带引用的事件（References 为该次调用的引用）。
	EventReferencesAdded = run.EventReferencesAdded

	RetrieveByTool = runner.RetrieveByTool
	RetrieveAuto   = runner.RetrieveAuto
	RetrieveBoth   = runner.RetrieveBoth
	// KnowledgeToolName 是内置知识检索工具名。
	KnowledgeToolName = contextmgr.KnowledgeToolName
	EmbedDocument     = port.EmbedDocument
	EmbedQuery        = port.EmbedQuery

	// LoadSkillToolName 是内置的按需加载 Skill 正文的工具名。
	LoadSkillToolName = contextmgr.LoadSkillToolName
)

// Skill 构造。
var (
	// CallInfoFrom 在工具内取出调用信息。
	CallInfoFrom = capability.CallInfoFrom
	// PrincipalFrom 在工具、Retriever、LLM 等扩展点内取出发起人身份（恢复与审批后执行时同样是发起人）。
	PrincipalFrom = run.PrincipalFrom
	// WithPrincipal 把发起人身份放进 ctx（单测中直接调用工具时使用）。
	WithPrincipal = run.WithPrincipal

	// ParseSkill 解析带 name / version / description 头部的 SKILL.md。
	ParseSkill = capability.ParseSkill
	// NewFSSkillProvider 读取 dir 下的 <name>/SKILL.md 与 *.md。
	NewFSSkillProvider = capability.NewFSSkillProvider
	// NewMemorySkillProvider 创建可热更新的 Skill 提供方。
	NewMemorySkillProvider = capability.NewMemorySkillProvider
	// ErrSkillNotFound 表示找不到指定名称或版本的 Skill。
	ErrSkillNotFound = capability.ErrSkillNotFound
	// NewMemoryVectorStore 创建内存向量存储（单测、示例与小型知识库）。
	NewMemoryVectorStore = knowledge.NewMemoryVectorStore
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
	// ErrRunNotLocal 表示运行正在其他实例上执行，且存储不支持跨实例取消。
	ErrRunNotLocal = engine.ErrRunNotLocal
	// ErrRunInterrupted 表示执行方失联，运行被标为中断。
	ErrRunInterrupted = run.ErrInterrupted
	// ErrEventStore 表示事件写不进事件流，执行中的运行因此停止。
	ErrEventStore = run.ErrEventStore
	// ErrLeaseUnsupported 表示存储不支持租约。
	ErrLeaseUnsupported = engine.ErrLeaseUnsupported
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
