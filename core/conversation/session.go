package conversation

import (
	"errors"
)

// ErrVersionConflict 表示乐观锁版本不匹配（同一会话被并发写入）。
var ErrVersionConflict = errors.New("conversation: session version conflict")

// ErrSessionNotFound 表示会话不存在。
var ErrSessionNotFound = errors.New("conversation: session not found")

// ErrSessionExists 表示创建的会话已存在。
var ErrSessionExists = errors.New("conversation: session already exists")

// Turn 是一个完整的原子轮次：用户输入 + 本轮全部助手/工具消息。
// 压缩与裁剪只在 Turn 边界上进行，保证 tool_call 与 tool_result 成对。
type Turn struct {
	Index    int       `json:"index"`
	RunID    string    `json:"run_id,omitempty"`
	Messages []Message `json:"messages"`
	Usage    Usage     `json:"usage"`
}

// Session 是会话聚合根。
//
// 不变量：
//   - Turns 只追加不覆写；
//   - 写入需携带 expectedVersion（乐观锁）；
//   - SummaryCursor 之前的轮次已移出上下文（并入 Summary 或被裁剪），只作留档。
type Session struct {
	ID            string `json:"id"`
	Version       int64  `json:"version"`
	Turns         []Turn `json:"turns"`
	Summary       string `json:"summary,omitempty"`
	SummaryCursor int    `json:"summary_cursor"`
	// WaitingRunID 是该会话上正在等待 Sync 审批的运行。非空时默认拒绝新运行。
	WaitingRunID string `json:"waiting_run_id,omitempty"`
}

// AppendTurn 追加一个轮次并推进版本号。expectedVersion 不符时返回 ErrVersionConflict。
func (s *Session) AppendTurn(expectedVersion int64, t Turn) error {
	if s.Version != expectedVersion {
		return ErrVersionConflict
	}
	t.Index = len(s.Turns)
	s.Turns = append(s.Turns, t)
	if t.RunID != "" && s.WaitingRunID == t.RunID {
		s.WaitingRunID = ""
	}
	s.Version++
	return nil
}

// MarkWaiting 记录挂起等待审批的运行。
func (s *Session) MarkWaiting(expectedVersion int64, runID string) error {
	if s.Version != expectedVersion {
		return ErrVersionConflict
	}
	s.WaitingRunID = runID
	s.Version++
	return nil
}

// ClearWaiting 清除挂起标记（运行取消或过期时）。runID 不匹配时不做任何事。
func (s *Session) ClearWaiting(runID string) bool {
	if s.WaitingRunID != runID {
		return false
	}
	s.WaitingRunID = ""
	s.Version++
	return true
}

// Window 返回送入模型的历史：SummaryCursor 之后各轮的消息，以及每轮在其中的起点。
func (s *Session) Window() (msgs []Message, bounds []int) {
	for _, t := range s.Turns[min(s.SummaryCursor, len(s.Turns)):] {
		bounds = append(bounds, len(msgs))
		msgs = append(msgs, t.Messages...)
	}
	return msgs, bounds
}

// AdvanceSummary 推进摘要游标并替换摘要（游标只进不退，且不超过轮次数）。
// 不推进版本号，需与同一次 AppendTurn 一起保存。返回是否发生变化。
func (s *Session) AdvanceSummary(cursor int, summary string) bool {
	if cursor <= s.SummaryCursor || cursor > len(s.Turns) {
		return false
	}
	s.SummaryCursor, s.Summary = cursor, summary
	return true
}

// Messages 展开全部轮次的消息。
func (s *Session) Messages() []Message {
	var out []Message
	for _, t := range s.Turns {
		out = append(out, t.Messages...)
	}
	return out
}
