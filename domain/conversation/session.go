package conversation

import (
	"context"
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
//   - SummaryCursor 之前的轮次已被摘要覆盖（M3）。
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

// Messages 展开全部轮次的消息。
func (s *Session) Messages() []Message {
	var out []Message
	for _, t := range s.Turns {
		out = append(out, t.Messages...)
	}
	return out
}

// SessionRepository 是 Session 聚合的仓储端口。实现必须返回副本。
type SessionRepository interface {
	// Get 读取会话，不存在时返回 ErrSessionNotFound。
	Get(ctx context.Context, id string) (*Session, error)
	// Create 创建会话，已存在时返回 ErrSessionExists。
	Create(ctx context.Context, s *Session) error
	// Save 以 expectedVersion 做 CAS 写入，不符时返回 ErrVersionConflict。
	Save(ctx context.Context, s *Session, expectedVersion int64) error
}
