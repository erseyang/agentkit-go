package run

import (
	"errors"
	"fmt"
	"sync/atomic"
)

// ErrBudgetExceeded 表示调用树共享预算耗尽。
var ErrBudgetExceeded = errors.New("run: budget exceeded")

// Budget 是预算上限，0 表示不限制。
type Budget struct {
	MaxSteps     int `json:"max_steps,omitempty"`
	MaxTokens    int `json:"max_tokens,omitempty"`
	MaxToolCalls int `json:"max_tool_calls,omitempty"`
}

// CallBudget 是整棵父子调用树原子共享的预算计数器，并发安全。
// 子 Agent 复用父 Run 的同一个 *CallBudget。
type CallBudget struct {
	limits    Budget
	steps     atomic.Int64
	tokens    atomic.Int64
	toolCalls atomic.Int64
}

// NewCallBudget 创建共享预算。
func NewCallBudget(b Budget) *CallBudget { return &CallBudget{limits: b} }

// RestoreCallBudget 按已用量恢复预算（挂起恢复时使用）。
func RestoreCallBudget(limits, used Budget) *CallBudget {
	c := &CallBudget{limits: limits}
	c.steps.Store(int64(used.MaxSteps))
	c.tokens.Store(int64(used.MaxTokens))
	c.toolCalls.Store(int64(used.MaxToolCalls))
	return c
}

// Limits 返回预算上限。
func (c *CallBudget) Limits() Budget { return c.limits }

// TakeStep 消耗一步推理。
func (c *CallBudget) TakeStep() error {
	return take(&c.steps, 1, c.limits.MaxSteps, "steps")
}

// TakeToolCall 消耗一次工具调用。
func (c *CallBudget) TakeToolCall() error {
	return take(&c.toolCalls, 1, c.limits.MaxToolCalls, "tool calls")
}

// AddTokens 计入 Token 消耗；超过上限时返回错误（已发生的消耗仍计入）。
func (c *CallBudget) AddTokens(n int) error {
	return take(&c.tokens, int64(n), c.limits.MaxTokens, "tokens")
}

// Used 返回当前已用量（字段含义为“已用”而非“上限”）。
func (c *CallBudget) Used() Budget {
	return Budget{
		MaxSteps:     int(c.steps.Load()),
		MaxTokens:    int(c.tokens.Load()),
		MaxToolCalls: int(c.toolCalls.Load()),
	}
}

func take(counter *atomic.Int64, n int64, limit int, what string) error {
	v := counter.Add(n)
	if limit > 0 && v > int64(limit) {
		return fmt.Errorf("%w: %s %d > %d", ErrBudgetExceeded, what, v, limit)
	}
	return nil
}
