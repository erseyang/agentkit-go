package conversation

import (
	"context"
	"sync"

	"go.qbxhub.com/agentkit-go/internal/clone"
)

// MemorySessionRepository 是 SessionRepository 的内存实现。
type MemorySessionRepository struct {
	mu       sync.Mutex
	sessions map[string]*Session
}

// NewMemorySessionRepository 创建内存会话仓储。
func NewMemorySessionRepository() *MemorySessionRepository {
	return &MemorySessionRepository{sessions: map[string]*Session{}}
}

var _ SessionRepository = (*MemorySessionRepository)(nil)

// Get 实现 SessionRepository。
func (m *MemorySessionRepository) Get(_ context.Context, id string) (*Session, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	s, ok := m.sessions[id]
	if !ok {
		return nil, ErrSessionNotFound
	}
	return clone.JSON(s), nil
}

// Create 实现 SessionRepository。
func (m *MemorySessionRepository) Create(_ context.Context, s *Session) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	if _, ok := m.sessions[s.ID]; ok {
		return ErrSessionExists
	}
	m.sessions[s.ID] = clone.JSON(s)
	return nil
}

// Save 实现 SessionRepository。
func (m *MemorySessionRepository) Save(_ context.Context, s *Session, expectedVersion int64) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	cur, ok := m.sessions[s.ID]
	if !ok {
		return ErrSessionNotFound
	}
	if cur.Version != expectedVersion {
		return ErrVersionConflict
	}
	m.sessions[s.ID] = clone.JSON(s)
	return nil
}
