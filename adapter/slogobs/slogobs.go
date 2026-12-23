// Package slogobs 是基于标准库 log/slog 的默认可观测实现。
//
// 默认脱敏：只记录事件类型、序号、工具名与长度等元数据，不记录模型输出与工具参数原文。
package slogobs

import (
	"context"
	"log/slog"

	"go.qbxhub.com/agentkit-go/core/run"
	"go.qbxhub.com/agentkit-go/port"
)

// Observer 实现 port.Observer。
type Observer struct {
	log *slog.Logger
	// LogDeltas 为 true 时也记录 text/reasoning 增量事件（默认关闭，量大）。
	LogDeltas bool
}

var _ port.Observer = (*Observer)(nil)

// New 创建观测器；logger 为空时使用 slog.Default()。
func New(logger *slog.Logger) *Observer {
	if logger == nil {
		logger = slog.Default()
	}
	return &Observer{log: logger}
}

// OnEvent 实现 port.Observer。
func (o *Observer) OnEvent(ctx context.Context, ev run.Event) {
	if !o.LogDeltas && (ev.Type == run.EventTextDelta || ev.Type == run.EventReasoningDelta) {
		return
	}
	attrs := []slog.Attr{
		slog.String("run_id", ev.RunID),
		slog.String("agent", ev.Agent),
		slog.Uint64("seq", ev.Seq),
		slog.Int("step", ev.Step),
	}
	if ev.ToolCall != nil {
		attrs = append(attrs, slog.String("tool", ev.ToolCall.Name), slog.Int("args_bytes", len(ev.ToolCall.Arguments)))
	}
	if r := ev.ToolResult; r != nil {
		attrs = append(attrs, slog.String("tool", r.Name), slog.Bool("is_error", r.IsError), slog.Int("result_bytes", len(r.Content)))
	}
	if u := ev.Usage; u != nil {
		attrs = append(attrs, slog.Int("prompt_tokens", u.PromptTokens), slog.Int("completion_tokens", u.CompletionTokens), slog.Int("cached_tokens", u.CachedTokens))
	}
	if u := ev.TotalUsage; u != nil {
		attrs = append(attrs, slog.Int("total_prompt_tokens", u.PromptTokens), slog.Int("total_completion_tokens", u.CompletionTokens), slog.Bool("usage_estimated", u.Estimated))
	}
	if m := ev.ModelCall; m != nil {
		attrs = append(attrs, slog.String("purpose", m.Purpose), slog.String("model", m.Model),
			slog.Int("prompt_tokens", m.Usage.PromptTokens), slog.Int("completion_tokens", m.Usage.CompletionTokens),
			slog.Int("cached_tokens", m.Usage.CachedTokens), slog.Bool("usage_estimated", m.Usage.Estimated))
		if m.Error != "" {
			attrs = append(attrs, slog.String("error", m.Error))
		}
	}
	level := slog.LevelInfo
	if c := ev.Compaction; c != nil {
		attrs = append(attrs, slog.Int("level", c.Level), slog.Int("before_tokens", c.BeforeTokens),
			slog.Int("after_tokens", c.AfterTokens), slog.Int("summarized", c.Summarized), slog.Int("dropped", c.Dropped))
		if c.Level >= 3 || c.Error != "" {
			// 三级裁剪会丢失信息，摘要失败说明降级，均需告警。
			level = slog.LevelWarn
			attrs = append(attrs, slog.String("error", c.Error))
		}
	}
	if ev.Type == run.EventRunFailed {
		level = slog.LevelError
		attrs = append(attrs, slog.String("error", ev.Error))
	}
	o.log.LogAttrs(ctx, level, "agentkit."+string(ev.Type), attrs...)
}
