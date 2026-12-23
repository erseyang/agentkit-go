package run

import (
	"errors"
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
	// EventReferencesAdded 表示一次工具调用附带了引用（References 给出这次的引用，不是完整引用表）。
	EventReferencesAdded EventType = "references_added"
	// EventModelCall 表示一次模型调用结束（ModelCall 给出该次用量）。每次调用恰好一个，
	// 包括没有工具调用的最后一步、失败或被取消的调用，以及上下文压缩的摘要调用。
	EventModelCall EventType = "model_call"
)

// ModelCall 的用途。
const (
	PurposeInference = "inference" // 推理循环中的一步
	PurposeSummary   = "summary"   // 上下文压缩生成摘要
)

// ModelCall 是一次模型调用的用量记录。
type ModelCall struct {
	Purpose string `json:"purpose"`
	// Model 是请求中指定的模型名；为空表示未指定，使用适配器配置的默认模型。
	Model string `json:"model,omitempty"`
	// Usage 仅为这一次调用的用量，不是累计值。请求被厂商拒绝（如限流、参数错误）时为零。
	Usage conversation.Usage `json:"usage"`
	// Error 是调用失败或中断的原因，成功时为空。
	Error string `json:"error,omitempty"`
}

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
	// CodeInterrupted 表示执行方失联，运行被标为中断。
	CodeInterrupted = "interrupted"
	// CodeEventStore 表示事件写不进事件流，运行被停止。
	CodeEventStore = "event_store"
)

// ErrEventStore 表示事件无法写入事件流。执行中的运行遇到它会停止并标为 failed，
// 而不是丢掉事件继续执行。
var ErrEventStore = errors.New("run: event store write failed")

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
	// Seq 在写入事件流时分配。只有开启增量合并时，Observer 收到的增量事件为 0（尚未写入）。
	Seq   uint64    `json:"seq"`
	RunID string    `json:"run_id"`
	Agent string    `json:"agent"`
	Type  EventType `json:"type"`
	// ChildRunID 只出现在从子 Agent 转发到根运行的事件上，是产生该事件的子运行；此时 RunID
	// 与 Seq 属于根运行，Agent 是子 Agent。可用它订阅子运行自己的完整事件流。
	ChildRunID string                 `json:"child_run_id,omitempty"`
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
	// Usage 与 TotalUsage 都是累计值，只出现在结束事件上（run_completed / run_failed /
	// run_cancelled / run_waiting / run_expired）：
	//
	//   - Usage 只含本运行自身的模型调用（推理与摘要），不含子 Agent；
	//   - TotalUsage = Usage + 全部后代子运行的用量。
	//
	// 两者都从运行首次开始时累计，挂起恢复后在原有基础上继续累加，不会清零。因此同一
	// RunID 的多个结束事件不能相加，应以 Seq 最大的一个为准。
	//
	// 统计时任选一种口径，不要混用：
	//
	//   - 逐次入账：累加所有运行（含子运行）的 model_call 事件，按 RunID + Seq 去重；
	//   - 按根运行：只取根运行最后一个结束事件的 TotalUsage；
	//   - 按 Agent：对每个运行（含子运行）取最后一个结束事件的 Usage 再相加。
	Usage      *conversation.Usage `json:"usage,omitempty"`
	TotalUsage *conversation.Usage `json:"total_usage,omitempty"`
	// ModelCall 是 model_call 的详情。
	ModelCall *ModelCall `json:"model_call,omitempty"`
	Error     string     `json:"error,omitempty"`
	Code      string     `json:"code,omitempty"`
	// Compaction 是 context_compacted 的压缩详情。
	Compaction *Compaction `json:"compaction,omitempty"`
	// Retrieval 是 knowledge_retrieved 的检索详情。
	Retrieval *Retrieval `json:"retrieval,omitempty"`
	// References 是 run_completed / run_waiting 时的完整引用表：调用树（含子 Agent）到此为止
	// 检索到的全部片段与工具附带的引用，按编号升序。模型未必都引用了，展示时按回答中的 [编号] 筛选。
	// 在 references_added 上只含该次工具调用附带的引用。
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

// RetrievedRef 是命中片段或工具附带来源的引用信息，Index 与交给模型的 [编号] 一致，
// 在一次运行（含子 Agent）内唯一；同一片段再次命中时编号不变。
// 工具附带的引用没有 DocID 与 Score。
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
	// Tool 是附带该引用的工具名；来自知识检索时为空。
	Tool string `json:"tool,omitempty"`
	// External 表示来自外部来源（如互联网），由工具标记。
	External bool `json:"external,omitempty"`
}

// SchemaVersion 是当前事件结构版本。
const SchemaVersion = 1
