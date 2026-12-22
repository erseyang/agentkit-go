package run

import (
	"time"

	"go.qbxhub.com/agentkit-go/core/conversation"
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

	// EventContextCompacted 表示上下文触发了压缩（Compaction 给出级别与效果）。
	EventContextCompacted EventType = "context_compacted"
	// EventKnowledgeRetrieved 表示完成了一次知识检索（Retrieval 给出命中的片段，用于展示引用与审计）。
	EventKnowledgeRetrieved EventType = "knowledge_retrieved"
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
	// Compaction 是 context_compacted 的压缩详情。
	Compaction *Compaction `json:"compaction,omitempty"`
	// Retrieval 是 knowledge_retrieved 的检索详情。
	Retrieval *Retrieval `json:"retrieval,omitempty"`
	// References 是 run_completed / run_waiting 时的完整引用表：调用树（含子 Agent）到此为止
	// 检索到的全部片段，按编号升序。模型未必都引用了，展示时按回答中的 [编号] 筛选。
	References []RetrievedRef `json:"references,omitempty"`
	// SchemaVersion 是事件结构版本，前端可据此兼容演进。
	SchemaVersion int `json:"schema_version,omitempty"`
}

// Compaction 描述一次上下文压缩。
type Compaction struct {
	// Level 是本次用到的最高级别：1 折叠 / 截断，2 摘要，3 整轮裁剪（信息丢失，应告警）。
	Level int `json:"level"`
	// BeforeTokens / AfterTokens 是压缩前后的估算 Token 数。
	BeforeTokens int `json:"before_tokens"`
	AfterTokens  int `json:"after_tokens"`
	Folded       int `json:"folded,omitempty"`     // 折叠的工具输出 / Skill 正文条数
	Summarized   int `json:"summarized,omitempty"` // 并入摘要的轮次数
	Dropped      int `json:"dropped,omitempty"`    // 被裁剪丢弃的轮次数
	// Error 是摘要失败等非致命错误（压缩会降级到下一级继续）。
	Error string `json:"error,omitempty"`
}

// Retrieval 描述一次知识检索（不含片段正文，避免事件流与审计中出现大段资料）。
type Retrieval struct {
	// Mode 是 auto（运行开始时自动检索）或 tool（模型调用 knowledge_search）。
	Mode   string         `json:"mode"`
	Query  string         `json:"query"`
	Chunks []RetrievedRef `json:"chunks,omitempty"`
	Error  string         `json:"error,omitempty"`
}

// RetrievedRef 是命中片段的引用信息，Index 与交给模型的 [编号] 一致，
// 在一次运行（含子 Agent）内唯一；同一片段再次命中时编号不变。
type RetrievedRef struct {
	Index  int     `json:"index"`
	ID     string  `json:"id"`
	DocID  string  `json:"doc_id"`
	Title  string  `json:"title,omitempty"`
	Source string  `json:"source,omitempty"`
	Score  float64 `json:"score"`
	// Metadata 原样带出 Chunk.Metadata（页码、段落、文档版本等）。其中可能包含租户、权限组等
	// 过滤字段，且事件流不经 Redactor 脱敏：转发给终端用户前应自行筛选。
	Metadata map[string]string `json:"metadata,omitempty"`
}

// SchemaVersion 是当前事件结构版本。
const SchemaVersion = 1
