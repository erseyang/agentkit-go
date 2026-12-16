package port

import (
	"context"
	"iter"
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

// EventSink 保存带序号的运行事件，支持断线后按序号续读（M2）。
type EventSink interface {
	// Append 写入事件并分配单调递增序号。
	Append(ctx context.Context, ev run.Event) (uint64, error)
	// Read 读取 afterSeq 之后的事件；未终止的 Run 会持续等待新事件。
	Read(ctx context.Context, runID string, afterSeq uint64) iter.Seq2[run.Event, error]
}

// Observer 接收领域事件投影出的技术指标 / 链路。实现必须并发安全且不阻塞。
type Observer interface {
	OnEvent(ctx context.Context, ev run.Event)
}

// AuditEntry 是一条安全审计记录（已经过 Redactor 脱敏）。
type AuditEntry struct {
	Time       time.Time
	RunID      string
	Principal  run.Principal
	Approver   string
	Action     string
	ToolName   string
	ToolCallID string
	Detail     map[string]string
}

// AuditLogger 是审计端口。
type AuditLogger interface {
	Log(ctx context.Context, e AuditEntry) error
}

// Redactor 对审计 / 观测内容脱敏。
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
