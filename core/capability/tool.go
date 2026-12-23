// Package capability 定义能力上下文：原子工具 Tool 与领域技能 Skill。
package capability

import (
	"context"
	"encoding/json"
)

// ActionKind 描述工具动作的风险级别，供 PolicyEngine 决策。
type ActionKind string

const (
	ActionRead        ActionKind = "read"
	ActionWrite       ActionKind = "write"
	ActionDestructive ActionKind = "destructive"
)

// JSONSchemaer 让自定义类型（如高精度 Decimal）提供自己的 JSON Schema。
// 结构体字段类型实现了它时，Schema 推导器直接使用其返回值。
type JSONSchemaer interface {
	JSONSchema() map[string]any
}

// ToolResponse 是工具的执行结果。
type ToolResponse struct {
	// Content 是回给模型的文本（通常是 JSON）。
	Content string
	// Untrusted 标记内容来自外部不可信数据，框架会加定界包裹以防间接 Prompt 注入。
	Untrusted bool
	// Pending 非空表示真实结果被延迟（如子 Agent 挂起等待审批）；
	// Content 此时是交给模型的占位结果。
	Pending *Pending
	// References 是本次结果依据的来源，与知识检索共用一套 [编号]。框架在 Content 之后附上
	// 带编号的来源列表供模型引用，并写入 references_added 事件与最终的引用表。
	// Content 中不要自行编号，否则会与框架分配的编号混淆；与来源一一对应的内容放在 Text 中。
	References []Reference
}

// Reference 是工具结果附带的一条引用。
type Reference struct {
	// ID 标识来源；为空时使用 Source。ID、Source 与 Metadata 都相同的引用沿用同一编号
	// （Source 为空时还要求来自同名工具），ID 与 Source 都为空则总是分配新编号。
	ID     string
	Title  string
	Source string // URL、文件路径或系统编号
	// Text 是该来源的内容或摘要，随编号交给模型，不写入 references_added 事件与引用表。可为空。
	Text     string
	Metadata map[string]string
	// External 表示来自外部（如互联网）。结果中只要有一条外部引用，就按 Untrusted 处理。
	External bool
}

// Pending 描述一个延迟的工具结果。
type Pending struct {
	// ApprovalIDs 是拿到真实结果前必须决策的审批单。
	ApprovalIDs []string
	// ChildRunID 是挂起的子运行，恢复时交给工具的 Resumer 继续。
	ChildRunID string
}

// Resumer 由能产生延迟结果的工具实现（如子 Agent 工具）。
// 父运行恢复时，框架调用它取回真实结果；返回值仍可带 Pending 表示继续等待。
type Resumer interface {
	ResumePending(ctx context.Context, p Pending) (ToolResponse, error)
}

// ToolSpec 是向模型暴露的工具描述。
type ToolSpec struct {
	Name        string          `json:"name"`
	Description string          `json:"description"`
	Parameters  json.RawMessage `json:"parameters"`
}

// Tool 是原子工具（“手脚”）。写操作必须调用业务应用服务，而非直接写库。
type Tool interface {
	Spec() ToolSpec
	Kind() ActionKind
	Call(ctx context.Context, args json.RawMessage) (ToolResponse, error)
}

// ApprovalBlocker 由需要强制阻塞等待审批结果的工具实现（BlockOnApproval）：
// 该工具触发 Sync 审批后，运行在本步结束时直接挂起，不再让模型继续推理。
type ApprovalBlocker interface {
	BlockOnApproval() bool
}

// CallInfo 是框架注入到工具 ctx 中的调用信息。
type CallInfo struct {
	RunID      string
	ToolCallID string
	// Approver 是批准本次调用的审批人；未经审批的调用为空。
	// 执行权限仍按发起人身份，审批人只用于审计。
	Approver string
}

// IdempotencyKey 返回 run_id + tool_call_id，业务写操作用它防重。
func (c CallInfo) IdempotencyKey() string { return c.RunID + ":" + c.ToolCallID }

type callInfoKey struct{}

// WithCallInfo 把调用信息放入 ctx。
func WithCallInfo(ctx context.Context, info CallInfo) context.Context {
	return context.WithValue(ctx, callInfoKey{}, info)
}

// CallInfoFrom 从 ctx 取出调用信息。
func CallInfoFrom(ctx context.Context) (CallInfo, bool) {
	info, ok := ctx.Value(callInfoKey{}).(CallInfo)
	return info, ok
}
