package port

import (
	"context"
	"time"

	"go.qbxhub.com/agentkit-go/domain/approval"
	"go.qbxhub.com/agentkit-go/domain/capability"
	"go.qbxhub.com/agentkit-go/domain/conversation"
	"go.qbxhub.com/agentkit-go/domain/run"
)

// VerdictKind 是风控裁决结果。
type VerdictKind string

const (
	VerdictAllow           VerdictKind = "allow"
	VerdictDeny            VerdictKind = "deny"
	VerdictRequireApproval VerdictKind = "require_approval"
)

// Verdict 是 PolicyEngine.Evaluate 的裁决。
type Verdict struct {
	Kind    VerdictKind
	Mode    approval.Mode     // Kind == VerdictRequireApproval 时有效
	Preview *approval.Preview // 可选的批量变更预览
	Reason  string
}

// PolicyEngine 是权限风控端口。
type PolicyEngine interface {
	// CanUse 事前过滤：决定工具 Schema 是否对当前用户暴露给模型。
	CanUse(ctx context.Context, p run.Principal, tool capability.ToolSpec, kind capability.ActionKind) bool
	// Evaluate 事中复核：对具体调用参数裁决放行 / 拒绝 / 需要审批。
	Evaluate(ctx context.Context, p run.Principal, call conversation.ToolCall, kind capability.ActionKind) (Verdict, error)
}

// EventSink 保存带序号的运行事件，支持断线后按序号续读。
//
// 序号在同一 RunID 内从 1 开始单调递增、无空洞。实现必须并发安全。
type EventSink interface {
	// Append 写入事件并分配序号，返回写入后的事件（含 Seq）。
	Append(ctx context.Context, ev run.Event) (run.Event, error)
	// Read 不阻塞地返回 afterSeq 之后最多 limit 条事件（limit <= 0 表示不限）。
	Read(ctx context.Context, runID string, afterSeq uint64, limit int) ([]run.Event, error)
	// Wait 阻塞直到 runID 出现序号大于 afterSeq 的事件，或 ctx 结束。
	Wait(ctx context.Context, runID string, afterSeq uint64) error
}

// Observer 接收领域事件投影出的技术指标 / 链路。实现必须并发安全且不阻塞。
type Observer interface {
	OnEvent(ctx context.Context, ev run.Event)
}

// AuditEntry 是一条安全审计记录（Detail 已经过 Redactor 脱敏）。
type AuditEntry struct {
	Time       time.Time
	RunID      string
	Agent      string
	Principal  run.Principal
	Approver   string
	Action     string // 取自领域事件类型，如 tool_call / approval_decided
	ToolName   string
	ToolCallID string
	ApprovalID string
	Detail     map[string]string
}

// AuditLogger 是审计端口。
type AuditLogger interface {
	Log(ctx context.Context, e AuditEntry) error
}

// Redactor 对审计内容脱敏。field 是 Detail 的键（如 "args"），value 是原文。
type Redactor interface {
	Redact(field, value string) string
}

// PrincipalCodec 把发起人身份封入 / 还原自运行快照。
type PrincipalCodec interface {
	Encode(p run.Principal) ([]byte, error)
	Decode(b []byte) (run.Principal, error)
}

// AdmissionController 做运行准入控制（并发配额、限流）。返回的 release 必须调用。
type AdmissionController interface {
	Admit(ctx context.Context, p run.Principal) (release func(), err error)
}
