package approval

import (
	"cmp"
	"context"
	"slices"
	"sync"

	"go.qbxhub.com/agentkit-go/internal/clone"
)

// MemoryRepository 是 Repository 的内存实现。
type MemoryRepository struct {
	mu    sync.Mutex
	items map[string]*Approval
}

// NewMemoryRepository 创建内存审批仓储。
func NewMemoryRepository() *MemoryRepository {
	return &MemoryRepository{items: map[string]*Approval{}}
}

var _ Repository = (*MemoryRepository)(nil)

// Create 实现 Repository。
func (m *MemoryRepository) Create(_ context.Context, a *Approval) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	if _, ok := m.items[a.ID]; ok {
		return ErrAlreadyExists
	}
	m.items[a.ID] = clone.JSON(a)
	return nil
}

// Get 实现 Repository。
func (m *MemoryRepository) Get(_ context.Context, id string) (*Approval, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	a, ok := m.items[id]
	if !ok {
		return nil, ErrNotFound
	}
	return clone.JSON(a), nil
}

// ListByRun 实现 Repository。
func (m *MemoryRepository) ListByRun(_ context.Context, runID string) ([]*Approval, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	var out []*Approval
	for _, a := range m.items {
		if a.RunID == runID || a.RootRunID == runID {
			out = append(out, clone.JSON(a))
		}
	}
	slices.SortFunc(out, func(a, b *Approval) int {
		if c := a.CreatedAt.Compare(b.CreatedAt); c != 0 {
			return c
		}
		return cmp.Compare(a.ID, b.ID)
	})
	return out, nil
}

// Save 实现 Repository。
func (m *MemoryRepository) Save(_ context.Context, a *Approval, expectedVersion int64) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	cur, ok := m.items[a.ID]
	if !ok {
		return ErrNotFound
	}
	if cur.Version != expectedVersion {
		return ErrVersionConflict
	}
	m.items[a.ID] = clone.JSON(a)
	return nil
}
