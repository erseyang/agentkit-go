package sqlstore

import (
	"cmp"
	"context"
	"database/sql"
	"errors"
	"fmt"
	"slices"
	"strconv"
	"time"

	"go.qbxhub.com/agentkit-go/core/run"
)

// executing 与索引 runs_lease_idx 的条件一致。
const executing = `status IN ('running', 'partially_waiting') AND lease_token > 0`

// now 返回当前 Unix 微秒的 SQL 表达式。PostgreSQL 用数据库时钟，避免各主机时钟不一致
// 导致误判租约过期；SQLite 的使用者都在同一台主机上，直接用本机时钟。
func (s *Store) now() string {
	if s.dialect == Postgres {
		return "CAST(EXTRACT(EPOCH FROM clock_timestamp()) * 1000000 AS bigint)"
	}
	return strconv.FormatInt(time.Now().UnixMicro(), 10)
}

func (s *Store) after(ttl time.Duration) string {
	return fmt.Sprintf("%s + %d", s.now(), ttl.Microseconds())
}

func (r runs) CreateWithLease(ctx context.Context, v *run.Run, ttl time.Duration) (run.Lease, error) {
	if err := r.create(ctx, v, 1, r.s.after(ttl)); err != nil {
		return run.Lease{}, err
	}
	return run.Lease{RunID: v.ID, Token: 1}, nil
}

func (r runs) ClaimForResumeWithLease(ctx context.Context, id string, expectedVersion int64, ttl time.Duration) (*run.Run, run.Lease, error) {
	v, err := r.Get(ctx, id)
	if err != nil {
		return nil, run.Lease{}, err
	}
	if v.Version != expectedVersion || v.Status != run.StatusWaiting {
		return nil, run.Lease{}, run.ErrVersionConflict
	}
	if err := v.TransitionTo(run.StatusRunning, time.Now()); err != nil {
		return nil, run.Lease{}, err
	}
	lease, err := r.grant(ctx, v, expectedVersion, ttl, "")
	if errors.Is(err, sql.ErrNoRows) {
		return nil, run.Lease{}, run.ErrVersionConflict
	}
	return v, lease, wrap("claim run", err)
}

// grant 在版本与附加条件都满足时保存 v 并发放新令牌，否则返回 sql.ErrNoRows。
func (r runs) grant(ctx context.Context, v *run.Run, expectedVersion int64, ttl time.Duration, cond string) (run.Lease, error) {
	data, err := encode(v)
	if err != nil {
		return run.Lease{}, err
	}
	l := run.Lease{RunID: v.ID}
	err = r.s.writeRow(ctx, `UPDATE {{prefix}}runs SET status = ?, version = ?, data = ?, updated_at = ?,
		lease_token = lease_token + 1, lease_until = `+r.s.after(ttl)+`, cancel_requested = 0
		WHERE id = ? AND version = ?`+cond+` RETURNING lease_token`,
		[]any{string(v.Status), v.Version, data, micros(v.UpdatedAt), v.ID, expectedVersion}, &l.Token)
	return l, err
}

func (r runs) RenewLease(ctx context.Context, l run.Lease, ttl time.Duration) (bool, error) {
	var requested int64
	err := r.s.writeRow(ctx, `UPDATE {{prefix}}runs SET lease_until = `+r.s.after(ttl)+`
		WHERE id = ? AND lease_token = ? RETURNING cancel_requested`, []any{l.RunID, l.Token}, &requested)
	if errors.Is(err, sql.ErrNoRows) {
		return false, run.ErrLeaseLost
	}
	return requested != 0, wrap("renew lease", err)
}

func (r runs) RequestCancel(ctx context.Context, id string) error {
	n, err := r.s.writeOne(ctx, `UPDATE {{prefix}}runs SET cancel_requested = 1 WHERE id = ? AND `+executing, id)
	if err != nil || n > 0 {
		return wrap("request cancel", err)
	}
	v, err := r.Get(ctx, id)
	switch {
	case err != nil:
		return err
	case v.Status.Executing():
		return run.ErrLeaseLost
	}
	return run.ErrVersionConflict
}

func (r runs) ExpiredLeases(ctx context.Context, limit int) ([]string, error) {
	query := `SELECT id FROM {{prefix}}runs WHERE ` + executing + ` AND lease_until < ` + r.s.now() + ` ORDER BY lease_until`
	if limit > 0 {
		query += fmt.Sprintf(" LIMIT %d", limit)
	}
	rows, err := r.s.db.QueryContext(ctx, r.s.q(query))
	if err != nil {
		return nil, wrap("list expired leases", err)
	}
	defer rows.Close()
	var ids []string
	for rows.Next() {
		var id string
		if err := rows.Scan(&id); err != nil {
			return nil, wrap("list expired leases", err)
		}
		ids = append(ids, id)
	}
	return ids, wrap("list expired leases", rows.Err())
}

func (r runs) TakeOverLease(ctx context.Context, id string, ttl time.Duration) (*run.Run, run.Lease, error) {
	v, err := r.Get(ctx, id)
	if errors.Is(err, run.ErrNotFound) {
		return nil, run.Lease{}, run.ErrLeaseLost
	}
	if err != nil {
		return nil, run.Lease{}, err
	}
	if !v.Status.Executing() {
		return nil, run.Lease{}, run.ErrLeaseLost
	}
	expected := v.Version
	v.Version++
	lease, err := r.grant(ctx, v, expected, ttl, ` AND `+executing+` AND lease_until < `+r.s.now())
	if errors.Is(err, sql.ErrNoRows) {
		return nil, run.Lease{}, run.ErrLeaseLost
	}
	return v, lease, wrap("take over lease", err)
}

func (r runs) ListByRoot(ctx context.Context, rootID string) ([]*run.Run, error) {
	rows, err := r.s.db.QueryContext(ctx, r.s.q(`SELECT data FROM {{prefix}}runs WHERE root_id = ?`), rootID)
	if err != nil {
		return nil, wrap("list runs", err)
	}
	defer rows.Close()
	var out []*run.Run
	for rows.Next() {
		var data string
		if err := rows.Scan(&data); err != nil {
			return nil, wrap("list runs", err)
		}
		v, err := decode[run.Run](data)
		if err != nil {
			return nil, wrap("list runs", err)
		}
		out = append(out, v)
	}
	slices.SortFunc(out, func(a, b *run.Run) int {
		return cmp.Or(a.CreatedAt.Compare(b.CreatedAt), cmp.Compare(a.ID, b.ID))
	})
	return out, wrap("list runs", rows.Err())
}
