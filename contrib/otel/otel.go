// Package otel 把 agentkit 领域事件投影为 OpenTelemetry 链路与指标，遵循 gen_ai.* 语义约定。
//
// 链路：
//   - 每段运行一个 "invoke_agent {agent}" span（挂起即结束，恢复时新开一段并以 Span Link
//     关联上一段，审批等待的时长不计入 span）；子 Agent 的运行 span 挂在父工具 span 下；
//   - 每次工具调用一个 "execute_tool {tool}" span；
//   - 上下文压缩、审批请求作为 span 事件记录。
//
// 指标：运行时长、步数、Token 用量（含缓存命中）、首 Token 延迟（TTFT）、工具时长、
// 审批与压缩次数。
//
// 默认不采集任何原文（输入、回复、工具参数与结果），CaptureContent 只开启工具参数与结果大小。
package otel

import (
	"context"
	"sync"
	"time"

	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/codes"
	"go.opentelemetry.io/otel/metric"
	"go.opentelemetry.io/otel/trace"

	agentkit "go.qbxhub.com/agentkit-go"
)

// ScopeName 是 Tracer / Meter 的 instrumentation scope。
const ScopeName = "go.qbxhub.com/agentkit-go/contrib/otel"

// 属性键（gen_ai.* 语义约定 + agentkit 扩展）。
const (
	attrOperation    = attribute.Key("gen_ai.operation.name")
	attrSystem       = attribute.Key("gen_ai.system")
	attrAgentName    = attribute.Key("gen_ai.agent.name")
	attrAgentID      = attribute.Key("gen_ai.agent.id")
	attrToolName     = attribute.Key("gen_ai.tool.name")
	attrToolCallID   = attribute.Key("gen_ai.tool.call.id")
	attrTokenType    = attribute.Key("gen_ai.token.type")
	attrInputTokens  = attribute.Key("gen_ai.usage.input_tokens")
	attrOutputTokens = attribute.Key("gen_ai.usage.output_tokens")
	attrErrorType    = attribute.Key("error.type")
	attrRunID        = attribute.Key("agentkit.run.id")
	attrStatus       = attribute.Key("agentkit.run.status")
	attrSteps        = attribute.Key("agentkit.run.steps")
	attrCachedTokens = attribute.Key("agentkit.usage.cached_tokens")
	attrApprovalID   = attribute.Key("agentkit.approval.id")
	attrApprovalMode = attribute.Key("agentkit.approval.mode")
	attrLevel        = attribute.Key("agentkit.compaction.level")
	attrArgsBytes    = attribute.Key("agentkit.tool.args_bytes")
	attrResultBytes  = attribute.Key("agentkit.tool.result_bytes")
)

// Config 配置 Observer。
type Config struct {
	TracerProvider trace.TracerProvider // 为空时不产生链路
	MeterProvider  metric.MeterProvider // 为空时不产生指标
	// System 写入 gen_ai.system（如 "openai"、"qwen"），可为空。
	System string
	// CaptureContent 为 true 时记录工具参数与结果的大小（仍不记录原文）。
	CaptureContent bool
}

// Observer 实现 agentkit.Observer。并发安全，处理事件不阻塞。
type Observer struct {
	cfg    Config
	tracer trace.Tracer

	runDuration  metric.Float64Histogram
	steps        metric.Int64Histogram
	tokens       metric.Int64Histogram
	ttft         metric.Float64Histogram
	toolDuration metric.Float64Histogram
	approvals    metric.Int64Counter
	compactions  metric.Int64Counter

	mu    sync.Mutex
	runs  map[string]*runState
	links map[string]trace.SpanContext // 已挂起运行的最后一段 span，用于恢复时建立 Link
	tools map[string]trace.Span        // 工具调用 ID → 正在执行的工具 span（子 Agent 的父 span）
}

type runState struct {
	span      trace.Span
	ctx       context.Context
	start     time.Time
	stepStart time.Time
	ttftDone  bool
	tools     map[string]toolState
	steps     int
}

type toolState struct {
	span  trace.Span
	start time.Time
}

var _ agentkit.Observer = (*Observer)(nil)

// noopSpan 用于未配置 TracerProvider 时（只统计指标）。
var noopSpan = trace.SpanFromContext(context.Background())

// New 创建 Observer。
func New(cfg Config) (*Observer, error) {
	o := &Observer{cfg: cfg, runs: map[string]*runState{}, links: map[string]trace.SpanContext{}, tools: map[string]trace.Span{}}
	if cfg.TracerProvider != nil {
		o.tracer = cfg.TracerProvider.Tracer(ScopeName)
	}
	if mp := cfg.MeterProvider; mp != nil {
		m := mp.Meter(ScopeName)
		var err error
		durationBuckets := metric.WithExplicitBucketBoundaries(0.01, 0.05, 0.1, 0.25, 0.5, 1, 2.5, 5, 10, 30, 60, 120, 300)
		if o.runDuration, err = m.Float64Histogram("gen_ai.client.operation.duration", metric.WithUnit("s"),
			metric.WithDescription("Agent run segment duration"), durationBuckets); err != nil {
			return nil, err
		}
		if o.tokens, err = m.Int64Histogram("gen_ai.client.token.usage", metric.WithUnit("{token}"),
			metric.WithDescription("Tokens used per run segment")); err != nil {
			return nil, err
		}
		if o.steps, err = m.Int64Histogram("agentkit.run.steps", metric.WithUnit("{step}"),
			metric.WithDescription("ReAct steps per run segment")); err != nil {
			return nil, err
		}
		if o.ttft, err = m.Float64Histogram("agentkit.time_to_first_token", metric.WithUnit("s"),
			metric.WithDescription("Time from step start to the first streamed token"), durationBuckets); err != nil {
			return nil, err
		}
		if o.toolDuration, err = m.Float64Histogram("agentkit.tool.duration", metric.WithUnit("s"),
			metric.WithDescription("Tool execution duration"), durationBuckets); err != nil {
			return nil, err
		}
		if o.approvals, err = m.Int64Counter("agentkit.approvals", metric.WithUnit("{approval}"),
			metric.WithDescription("Approvals requested")); err != nil {
			return nil, err
		}
		if o.compactions, err = m.Int64Counter("agentkit.context.compactions", metric.WithUnit("{compaction}"),
			metric.WithDescription("Context compactions by level")); err != nil {
			return nil, err
		}
	}
	return o, nil
}

// OnEvent 实现 agentkit.Observer。
func (o *Observer) OnEvent(ctx context.Context, ev agentkit.StreamEvent) {
	o.mu.Lock()
	defer o.mu.Unlock()
	now := ev.Time
	if now.IsZero() {
		now = time.Now()
	}
	switch ev.Type {
	case agentkit.EventRunStarted, agentkit.EventRunResumed:
		o.startRun(ctx, ev, now)
	case agentkit.EventTextDelta, agentkit.EventReasoningDelta:
		if rs := o.runs[ev.RunID]; rs != nil && !rs.ttftDone {
			rs.ttftDone = true
			if o.ttft != nil {
				o.ttft.Record(rs.ctx, now.Sub(rs.stepStart).Seconds(), metric.WithAttributes(attrAgentName.String(ev.Agent)))
			}
		}
	case agentkit.EventToolCall:
		o.startTool(ev, now)
	case agentkit.EventToolResult:
		o.endTool(ev, now)
	case agentkit.EventStepCompleted:
		if rs := o.runs[ev.RunID]; rs != nil {
			rs.steps = max(rs.steps, ev.Step)
			rs.stepStart, rs.ttftDone = now, false
		}
	case agentkit.EventApprovalRequested:
		if rs := o.runs[ev.RunID]; rs != nil {
			rs.span.AddEvent("approval_requested", trace.WithTimestamp(now),
				trace.WithAttributes(attrApprovalID.String(ev.ApprovalID), attrApprovalMode.String(ev.ApprovalMode)))
			if o.approvals != nil {
				o.approvals.Add(rs.ctx, 1, metric.WithAttributes(attrAgentName.String(ev.Agent), attrApprovalMode.String(ev.ApprovalMode)))
			}
		}
	case agentkit.EventContextCompacted:
		if rs := o.runs[ev.RunID]; rs != nil && ev.Compaction != nil {
			c := ev.Compaction
			rs.span.AddEvent("context_compacted", trace.WithTimestamp(now), trace.WithAttributes(
				attrLevel.Int(c.Level),
				attribute.Int("agentkit.compaction.before_tokens", c.BeforeTokens),
				attribute.Int("agentkit.compaction.after_tokens", c.AfterTokens),
				attribute.Int("agentkit.compaction.dropped", c.Dropped)))
			if o.compactions != nil {
				o.compactions.Add(rs.ctx, 1, metric.WithAttributes(attrAgentName.String(ev.Agent), attrLevel.Int(c.Level)))
			}
		}
	case agentkit.EventRunCompleted, agentkit.EventRunWaiting, agentkit.EventRunFailed,
		agentkit.EventRunCancelled, agentkit.EventRunExpired:
		o.endRun(ev, now)
	}
}

func (o *Observer) startRun(ctx context.Context, ev agentkit.StreamEvent, now time.Time) {
	if old := o.runs[ev.RunID]; old != nil { // 防御：未结束的旧段
		old.span.End(trace.WithTimestamp(now))
	}
	rs := &runState{start: now, stepStart: now, tools: map[string]toolState{}, ctx: ctx}
	attrs := []attribute.KeyValue{
		attrOperation.String("invoke_agent"), attrAgentName.String(ev.Agent),
		attrAgentID.String(ev.Agent), attrRunID.String(ev.RunID),
	}
	if o.cfg.System != "" {
		attrs = append(attrs, attrSystem.String(o.cfg.System))
	}
	opts := []trace.SpanStartOption{trace.WithTimestamp(now), trace.WithAttributes(attrs...), trace.WithSpanKind(trace.SpanKindInternal)}
	if prev, ok := o.links[ev.RunID]; ok {
		opts = append(opts, trace.WithLinks(trace.Link{SpanContext: prev,
			Attributes: []attribute.KeyValue{attribute.String("agentkit.link", "resumed_from")}}))
		delete(o.links, ev.RunID)
	}
	parent := ctx
	// 子 Agent：挂到正在执行的父工具 span 下（父工具调用 ID 由引擎放进 ctx）。
	if info, ok := agentkit.CallInfoFrom(ctx); ok {
		if s, ok := o.tools[info.ToolCallID]; ok {
			parent = trace.ContextWithSpan(ctx, s)
		}
	}
	if o.tracer != nil {
		rs.ctx, rs.span = o.tracer.Start(parent, "invoke_agent "+ev.Agent, opts...)
	} else {
		rs.span = noopSpan
	}
	o.runs[ev.RunID] = rs
}

func (o *Observer) endRun(ev agentkit.StreamEvent, now time.Time) {
	rs := o.runs[ev.RunID]
	if rs == nil {
		return
	}
	delete(o.runs, ev.RunID)
	for id, ts := range rs.tools { // 未收到结果的工具（如被取消）
		ts.span.SetStatus(codes.Error, "not completed")
		ts.span.End(trace.WithTimestamp(now))
		delete(o.tools, id)
	}
	status := string(ev.Type)
	steps := max(rs.steps, ev.Step)
	attrs := []attribute.KeyValue{attrStatus.String(status), attrSteps.Int(steps)}
	if u := ev.Usage; u != nil {
		attrs = append(attrs, attrInputTokens.Int(u.PromptTokens), attrOutputTokens.Int(u.CompletionTokens), attrCachedTokens.Int(u.CachedTokens))
	}
	rs.span.SetAttributes(attrs...)
	switch ev.Type {
	case agentkit.EventRunFailed, agentkit.EventRunExpired:
		rs.span.SetStatus(codes.Error, ev.Error)
		errType := ev.Code
		if errType == "" {
			errType = "error"
		}
		rs.span.SetAttributes(attrErrorType.String(errType))
	case agentkit.EventRunWaiting:
		o.links[ev.RunID] = rs.span.SpanContext()
	}
	rs.span.End(trace.WithTimestamp(now))

	mattrs := metric.WithAttributes(attrOperation.String("invoke_agent"), attrAgentName.String(ev.Agent), attrStatus.String(status))
	if o.runDuration != nil {
		o.runDuration.Record(rs.ctx, now.Sub(rs.start).Seconds(), mattrs)
		o.steps.Record(rs.ctx, int64(steps), mattrs)
		if u := ev.Usage; u != nil {
			agent := attrAgentName.String(ev.Agent)
			o.tokens.Record(rs.ctx, int64(u.PromptTokens), metric.WithAttributes(agent, attrTokenType.String("input")))
			o.tokens.Record(rs.ctx, int64(u.CompletionTokens), metric.WithAttributes(agent, attrTokenType.String("output")))
			o.tokens.Record(rs.ctx, int64(u.CachedTokens), metric.WithAttributes(agent, attrTokenType.String("cached_input")))
		}
	}
}

func (o *Observer) startTool(ev agentkit.StreamEvent, now time.Time) {
	rs := o.runs[ev.RunID]
	if rs == nil || ev.ToolCall == nil || o.tracer == nil {
		if rs != nil && ev.ToolCall != nil {
			rs.tools[ev.ToolCall.ID] = toolState{span: noopSpan, start: now}
		}
		return
	}
	call := ev.ToolCall
	attrs := []attribute.KeyValue{attrOperation.String("execute_tool"), attrToolName.String(call.Name), attrToolCallID.String(call.ID)}
	if o.cfg.CaptureContent {
		attrs = append(attrs, attrArgsBytes.Int(len(call.Arguments)))
	}
	_, span := o.tracer.Start(rs.ctx, "execute_tool "+call.Name, trace.WithTimestamp(now), trace.WithAttributes(attrs...))
	rs.tools[call.ID] = toolState{span: span, start: now}
	o.tools[call.ID] = span
}

func (o *Observer) endTool(ev agentkit.StreamEvent, now time.Time) {
	rs := o.runs[ev.RunID]
	r := ev.ToolResult
	if rs == nil || r == nil {
		return
	}
	ts, ok := rs.tools[r.ToolCallID]
	if !ok {
		return
	}
	delete(rs.tools, r.ToolCallID)
	delete(o.tools, r.ToolCallID)
	if r.IsError {
		ts.span.SetStatus(codes.Error, "tool error")
		ts.span.SetAttributes(attrErrorType.String("tool_error"))
	}
	if o.cfg.CaptureContent {
		ts.span.SetAttributes(attrResultBytes.Int(len(r.Content)))
	}
	ts.span.End(trace.WithTimestamp(now))
	if o.toolDuration != nil {
		o.toolDuration.Record(rs.ctx, now.Sub(ts.start).Seconds(), metric.WithAttributes(
			attrToolName.String(r.Name), attribute.Bool("agentkit.tool.error", r.IsError)))
	}
}
