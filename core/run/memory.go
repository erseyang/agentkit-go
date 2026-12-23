package run

import (
	"cmp"
	"context"
	"slices"
	"sync"
	"time"

	"go.qbxhub.com/agentkit-go/internal/clone"
)

// MemoryRepository 是 Repository 的内存实现。
type MemoryRepository struct {
	mu     sync.Mutex
	runs   map[string]*Run
	leases map[string]*memoryLease
}

type memoryLease struct {
	token  int64
	until  time.Time
	cancel bool
}

// NewMemoryRepository 创建内存 Run 仓储。
func NewMemoryRepository() *MemoryRepository {
	return &MemoryRepository{runs: map[string]*Run{}, leases: map[string]*memoryLease{}}
}

var _ LeaseRepository = (*MemoryRepository)(nil)

// Create 实现 Repository。
func (m *MemoryRepository) Create(_ context.Context, r *Run) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.create(r)
}

func (m *MemoryRepository) create(r *Run) error {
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
	return m.claim(id, expectedVersion)
}

func (m *MemoryRepository) claim(id string, expectedVersion int64) (*Run, error) {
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

// grant 发放一个新令牌。调用方持有锁。
func (m *MemoryRepository) grant(id string, ttl time.Duration) Lease {
	l := m.leases[id]
	if l == nil {
		l = &memoryLease{}
		m.leases[id] = l
	}
	l.token++
	l.until, l.cancel = time.Now().Add(ttl), false
	return Lease{RunID: id, Token: l.token}
}

// CreateWithLease 实现 LeaseRepository。
func (m *MemoryRepository) CreateWithLease(_ context.Context, r *Run, ttl time.Duration) (Lease, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if err := m.create(r); err != nil {
		return Lease{}, err
	}
	return m.grant(r.ID, ttl), nil
}

// ClaimForResumeWithLease 实现 LeaseRepository。
func (m *MemoryRepository) ClaimForResumeWithLease(_ context.Context, id string, expectedVersion int64, ttl time.Duration) (*Run, Lease, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	r, err := m.claim(id, expectedVersion)
	if err != nil {
		return nil, Lease{}, err
	}
	return r, m.grant(id, ttl), nil
}

// RenewLease 实现 LeaseRepository。
func (m *MemoryRepository) RenewLease(_ context.Context, l Lease, ttl time.Duration) (bool, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	cur := m.leases[l.RunID]
	if cur == nil || cur.token != l.Token {
		return false, ErrLeaseLost
	}
	cur.until = time.Now().Add(ttl)
	return cur.cancel, nil
}

// RequestCancel 实现 LeaseRepository。
func (m *MemoryRepository) RequestCancel(_ context.Context, id string) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	r, l := m.runs[id], m.leases[id]
	switch {
	case r == nil:
		return ErrNotFound
	case !r.Status.Executing():
		return ErrVersionConflict
	case l == nil:
		return ErrLeaseLost
	}
	l.cancel = true
	return nil
}

func (m *MemoryRepository) expired(id string, now time.Time) bool {
	r, l := m.runs[id], m.leases[id]
	return r != nil && l != nil && r.Status.Executing() && l.until.Before(now)
}

// ExpiredLeases 实现 LeaseRepository。
func (m *MemoryRepository) ExpiredLeases(_ context.Context, limit int) ([]string, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	var ids []string
	now := time.Now()
	for id := range m.leases {
		if m.expired(id, now) {
			ids = append(ids, id)
		}
	}
	slices.SortFunc(ids, func(a, b string) int { return m.leases[a].until.Compare(m.leases[b].until) })
	if limit > 0 && len(ids) > limit {
		ids = ids[:limit]
	}
	return ids, nil
}

// TakeOverLease 实现 LeaseRepository。
func (m *MemoryRepository) TakeOverLease(_ context.Context, id string, ttl time.Duration) (*Run, Lease, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if !m.expired(id, time.Now()) {
		return nil, Lease{}, ErrLeaseLost
	}
	m.runs[id].Version++
	return clone.JSON(m.runs[id]), m.grant(id, ttl), nil
}

// ListByRoot 实现 LeaseRepository。
func (m *MemoryRepository) ListByRoot(_ context.Context, rootID string) ([]*Run, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	var out []*Run
	for _, r := range m.runs {
		if r.RootID == rootID {
			out = append(out, clone.JSON(r))
		}
	}
	slices.SortFunc(out, func(a, b *Run) int { return cmp.Or(a.CreatedAt.Compare(b.CreatedAt), cmp.Compare(a.ID, b.ID)) })
	return out, nil
}
