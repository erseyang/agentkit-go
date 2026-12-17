package memory

import (
	"cmp"
	"context"
	"slices"
	"sync"
	"time"

	"go.qbxhub.com/agentkit-go/domain/approval"
	"go.qbxhub.com/agentkit-go/domain/conversation"
	"go.qbxhub.com/agentkit-go/domain/run"
)

// RunRepository 是 run.RunRepository 的内存实现。
type RunRepository struct {
	mu   sync.Mutex
	runs map[string]*run.Run
}

// NewRunRepository 创建内存 Run 仓储。
func NewRunRepository() *RunRepository { return &RunRepository{runs: map[string]*run.Run{}} }

var _ run.RunRepository = (*RunRepository)(nil)

// Create 实现 run.RunRepository。
func (m *RunRepository) Create(_ context.Context, r *run.Run) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	if _, ok := m.runs[r.ID]; ok {
		return run.ErrAlreadyExists
	}
	m.runs[r.ID] = clone(r)
	return nil
}

// Get 实现 run.RunRepository。
func (m *RunRepository) Get(_ context.Context, id string) (*run.Run, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	r, ok := m.runs[id]
	if !ok {
		return nil, run.ErrNotFound
	}
	return clone(r), nil
}

// Save 实现 run.RunRepository。
func (m *RunRepository) Save(_ context.Context, r *run.Run, expectedVersion int64) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	cur, ok := m.runs[r.ID]
	if !ok {
		return run.ErrNotFound
	}
	if cur.Version != expectedVersion {
		return run.ErrVersionConflict
	}
	m.runs[r.ID] = clone(r)
	return nil
}

// ClaimForResume 实现 run.RunRepository。
func (m *RunRepository) ClaimForResume(_ context.Context, id string, expectedVersion int64) (*run.Run, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	cur, ok := m.runs[id]
	if !ok {
		return nil, run.ErrNotFound
	}
	if cur.Version != expectedVersion || cur.Status != run.StatusWaiting {
		return nil, run.ErrVersionConflict
	}
	next := clone(cur)
	if err := next.TransitionTo(run.StatusRunning, time.Now()); err != nil {
		return nil, err
	}
	m.runs[id] = next
	return clone(next), nil
}

// ApprovalRepository 是 approval.ApprovalRepository 的内存实现。
type ApprovalRepository struct {
	mu    sync.Mutex
	items map[string]*approval.Approval
}

// NewApprovalRepository 创建内存审批仓储。
func NewApprovalRepository() *ApprovalRepository {
	return &ApprovalRepository{items: map[string]*approval.Approval{}}
}

var _ approval.ApprovalRepository = (*ApprovalRepository)(nil)

// Create 实现 approval.ApprovalRepository。
func (m *ApprovalRepository) Create(_ context.Context, a *approval.Approval) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	if _, ok := m.items[a.ID]; ok {
		return approval.ErrAlreadyExists
	}
	m.items[a.ID] = clone(a)
	return nil
}

// Get 实现 approval.ApprovalRepository。
func (m *ApprovalRepository) Get(_ context.Context, id string) (*approval.Approval, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	a, ok := m.items[id]
	if !ok {
		return nil, approval.ErrNotFound
	}
	return clone(a), nil
}

// ListByRun 实现 approval.ApprovalRepository。
func (m *ApprovalRepository) ListByRun(_ context.Context, runID string) ([]*approval.Approval, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	var out []*approval.Approval
	for _, a := range m.items {
		if a.RunID == runID || a.RootRunID == runID {
			out = append(out, clone(a))
		}
	}
	slices.SortFunc(out, func(a, b *approval.Approval) int {
		if c := a.CreatedAt.Compare(b.CreatedAt); c != 0 {
			return c
		}
		return cmp.Compare(a.ID, b.ID)
	})
	return out, nil
}

// Save 实现 approval.ApprovalRepository。
func (m *ApprovalRepository) Save(_ context.Context, a *approval.Approval, expectedVersion int64) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	cur, ok := m.items[a.ID]
	if !ok {
		return approval.ErrNotFound
	}
	if cur.Version != expectedVersion {
		return approval.ErrVersionConflict
	}
	m.items[a.ID] = clone(a)
	return nil
}

// SessionRepository 是 conversation.SessionRepository 的内存实现。
type SessionRepository struct {
	mu       sync.Mutex
	sessions map[string]*conversation.Session
}

// NewSessionRepository 创建内存会话仓储。
func NewSessionRepository() *SessionRepository {
	return &SessionRepository{sessions: map[string]*conversation.Session{}}
}

var _ conversation.SessionRepository = (*SessionRepository)(nil)

// Get 实现 conversation.SessionRepository。
func (m *SessionRepository) Get(_ context.Context, id string) (*conversation.Session, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	s, ok := m.sessions[id]
	if !ok {
		return nil, conversation.ErrSessionNotFound
	}
	return clone(s), nil
}

// Create 实现 conversation.SessionRepository。
func (m *SessionRepository) Create(_ context.Context, s *conversation.Session) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	if _, ok := m.sessions[s.ID]; ok {
		return conversation.ErrSessionExists
	}
	m.sessions[s.ID] = clone(s)
	return nil
}

// Save 实现 conversation.SessionRepository。
func (m *SessionRepository) Save(_ context.Context, s *conversation.Session, expectedVersion int64) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	cur, ok := m.sessions[s.ID]
	if !ok {
		return conversation.ErrSessionNotFound
	}
	if cur.Version != expectedVersion {
		return conversation.ErrVersionConflict
	}
	m.sessions[s.ID] = clone(s)
	return nil
}
