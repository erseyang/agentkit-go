// Package projection 把领域事件统一投影到三个出口：
// 事件流 EventSink（推送给调用方的 StreamEvent）、安全审计 AuditLogger（经 Redactor 脱敏）
// 与技术观测 Observer。三方都来自同一份事件，数据完全一致，主循环无需埋点。
package projection

import (
	"cmp"
	"context"
	"encoding/json"
	"strconv"
	"strings"
	"time"

	"go.qbxhub.com/agentkit-go/core/run"
	"go.qbxhub.com/agentkit-go/port"
)

// Projector 投影一个运行的事件。并发安全（只要各出口并发安全）。
type Projector struct {
	Sink      run.EventSink // 必填
	Observer  port.Observer // 可选
	Audit     port.AuditLogger
	Redactor  port.Redactor // 为空时使用 DefaultRedactor
	Principal run.Principal // 写入审计的发起人
	RunID     string        // 事件流 ID（根运行）
	Agent     string
	// Token 是执行方的租约令牌。非 0 时 Sink 必须实现 run.FencedEventSink；
	// 失去租约后 Emit 返回 run.ErrLeaseLost，不写入也不投影。
	Token int64
	// OnAuditError 接收审计写入失败（审计不应阻断运行）；可选。
	OnAuditError func(error)
}

// Emit 补齐事件元数据，写入事件流并投影到审计与观测。返回带 Seq 的事件。
//
// 持久化使用不随调用方取消的 ctx，保证运行被取消时终态事件仍能写入。
func (p *Projector) Emit(ctx context.Context, ev run.Event) (run.Event, error) {
	if ev.RunID == "" {
		ev.RunID = p.RunID
	}
	if ev.Agent == "" {
		ev.Agent = p.Agent
	}
	if ev.Time.IsZero() {
		ev.Time = time.Now()
	}
	ev.SchemaVersion = run.SchemaVersion
	// Observer 与审计据 ctx 中的发起人按人统计；恢复或决策请求的 ctx 可能带的是审批人。
	pctx := run.WithPrincipal(context.WithoutCancel(ctx), p.Principal)
	var stored run.Event
	var err error
	if p.Token != 0 {
		stored, err = p.Sink.(run.FencedEventSink).AppendFenced(pctx, ev, p.Token)
	} else {
		stored, err = p.Sink.Append(pctx, ev)
	}
	if err != nil {
		return ev, err
	}
	if p.Observer != nil {
		p.Observer.OnEvent(pctx, stored)
	}
	if p.Audit != nil {
		if entry, ok := p.auditEntry(stored); ok {
			if err := p.Audit.Log(pctx, entry); err != nil && p.OnAuditError != nil {
				p.OnAuditError(err)
			}
		}
	}
	return stored, nil
}

// auditEntry 选取安全相关事件生成审计记录；增量文本等不进审计。
func (p *Projector) auditEntry(ev run.Event) (port.AuditEntry, bool) {
	e := port.AuditEntry{
		Time:       ev.Time,
		RunID:      ev.RunID,
		Agent:      ev.Agent,
		Principal:  p.Principal,
		Approver:   ev.Approver,
		Action:     string(ev.Type),
		ApprovalID: ev.ApprovalID,
		Detail:     map[string]string{},
	}
	switch ev.Type {
	case run.EventRunStarted, run.EventRunResumed, run.EventRunCompleted, run.EventRunWaiting,
		run.EventRunCancelled, run.EventRunExpired, run.EventApprovalDecided:
	case run.EventRunFailed:
		e.Detail["error"] = ev.Error
		if ev.Code != "" {
			e.Detail["code"] = ev.Code
		}
	case run.EventToolCall:
		if ev.ToolCall == nil {
			return e, false
		}
		e.ToolName, e.ToolCallID = ev.ToolCall.Name, ev.ToolCall.ID
		e.Detail["args"] = string(ev.ToolCall.Arguments)
	case run.EventToolResult:
		if ev.ToolResult == nil {
			return e, false
		}
		e.ToolName, e.ToolCallID = ev.ToolResult.Name, ev.ToolResult.ToolCallID
		e.Detail["is_error"] = strconv.FormatBool(ev.ToolResult.IsError)
		e.Detail["bytes"] = strconv.Itoa(len(ev.ToolResult.Content))
	case run.EventApprovalRequested:
		e.Detail["mode"] = ev.ApprovalMode
		if ev.ToolCall != nil {
			e.ToolName, e.ToolCallID = ev.ToolCall.Name, ev.ToolCall.ID
			e.Detail["args"] = string(ev.ToolCall.Arguments)
		}
	case run.EventKnowledgeRetrieved:
		// 记录访问了哪些文档（合规审计），不记录片段正文。
		if ev.Retrieval == nil {
			return e, false
		}
		e.Detail["mode"] = ev.Retrieval.Mode
		e.Detail["query"] = ev.Retrieval.Query
		docs := make([]string, 0, len(ev.Retrieval.Chunks))
		for _, c := range ev.Retrieval.Chunks {
			docs = append(docs, c.DocID)
		}
		e.Detail["docs"] = strings.Join(docs, ",")
		if ev.Retrieval.Error != "" {
			e.Detail["error"] = ev.Retrieval.Error
		}
	case run.EventReferencesAdded:
		if len(ev.References) == 0 {
			return e, false
		}
		e.ToolName = ev.References[0].Tool
		srcs := make([]string, 0, len(ev.References))
		for _, r := range ev.References {
			srcs = append(srcs, cmp.Or(r.Source, r.ID))
		}
		e.Detail["sources"] = strings.Join(srcs, ",")
	default:
		return e, false
	}
	r := p.Redactor
	if r == nil {
		r = DefaultRedactor
	}
	for k, v := range e.Detail {
		e.Detail[k] = r.Redact(k, v)
	}
	return e, true
}

// KeyRedactor 把 JSON 中键名包含任一敏感词（不区分大小写）的值替换为 "***"。
// 非 JSON 内容原样返回。
type KeyRedactor struct {
	Keys []string
}

// DefaultRedactor 屏蔽常见凭证与个人敏感字段。
var DefaultRedactor = KeyRedactor{Keys: []string{
	"password", "passwd", "secret", "token", "api_key", "apikey", "authorization",
	"credential", "card", "cvv", "id_card", "idcard", "ssn", "phone", "mobile",
}}

// Redact 实现 port.Redactor。
func (k KeyRedactor) Redact(_ string, value string) string {
	v := strings.TrimSpace(value)
	if v == "" || (v[0] != '{' && v[0] != '[') {
		return value
	}
	var data any
	dec := json.NewDecoder(strings.NewReader(v))
	dec.UseNumber()
	if err := dec.Decode(&data); err != nil {
		return value
	}
	b, err := json.Marshal(k.walk(data))
	if err != nil {
		return value
	}
	return string(b)
}

func (k KeyRedactor) walk(v any) any {
	switch x := v.(type) {
	case map[string]any:
		for key, val := range x {
			if k.sensitive(key) {
				x[key] = "***"
			} else {
				x[key] = k.walk(val)
			}
		}
	case []any:
		for i := range x {
			x[i] = k.walk(x[i])
		}
	}
	return v
}

func (k KeyRedactor) sensitive(key string) bool {
	key = strings.ToLower(key)
	for _, s := range k.Keys {
		if strings.Contains(key, s) {
			return true
		}
	}
	return false
}
