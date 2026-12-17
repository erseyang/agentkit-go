package run

import (
	"context"
	"sync"
	"time"

	"go.qbxhub.com/agentkit-go/internal/clone"
)

// MemoryRepository 是 Repository 的内存实现。
type MemoryRepository struct {
	mu   sync.Mutex
	runs map[string]*Run
}

// NewMemoryRepository 创建内存 Run 仓储。
func NewMemoryRepository() *MemoryRepository { return &MemoryRepository{runs: map[string]*Run{}} }

var _ Repository = (*MemoryRepository)(nil)

// Create 实现 Repository。
func (m *MemoryRepository) Create(_ context.Context, r *Run) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	if _, ok := m.runs[r.ID]; ok {
		return ErrAlreadyExists
	}
	m.runs[r.ID] = clone.JSON(r)
	return nil
}

// Get 实现 Repository。
func (m *MemoryRepository) Get(_ context.Context, id string) (*Run, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	r, ok := m.runs[id]
	if !ok {
		return nil, ErrNotFound
	}
	return clone.JSON(r), nil
}

// Save 实现 Repository。
func (m *MemoryRepository) Save(_ context.Context, r *Run, expectedVersion int64) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	cur, ok := m.runs[r.ID]
	if !ok {
		return ErrNotFound
	}
	if cur.Version != expectedVersion {
		return ErrVersionConflict
	}
	m.runs[r.ID] = clone.JSON(r)
	return nil
}

// ClaimForResume 实现 Repository。
func (m *MemoryRepository) ClaimForResume(_ context.Context, id string, expectedVersion int64) (*Run, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	cur, ok := m.runs[id]
	if !ok {
		return nil, ErrNotFound
	}
	if cur.Version != expectedVersion || cur.Status != StatusWaiting {
		return nil, ErrVersionConflict
	}
	next := clone.JSON(cur)
	if err := next.TransitionTo(StatusRunning, time.Now()); err != nil {
		return nil, err
	}
	m.runs[id] = next
	return clone.JSON(next), nil
}
