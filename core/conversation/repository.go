package conversation

import "context"

// SessionRepository 是 Session 聚合的仓储端口。实现必须返回副本。
type SessionRepository interface {
	// Get 读取会话，不存在时返回 ErrSessionNotFound。
	Get(ctx context.Context, id string) (*Session, error)
	// Create 创建会话，已存在时返回 ErrSessionExists。
	Create(ctx context.Context, s *Session) error
	// Save 以 expectedVersion 做 CAS 写入，不符时返回 ErrVersionConflict。
	Save(ctx context.Context, s *Session, expectedVersion int64) error
}
