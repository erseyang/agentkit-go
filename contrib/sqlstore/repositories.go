package sqlstore

import (
	"cmp"
	"context"
	"database/sql"
	"errors"
	"fmt"
	"slices"
	"time"

	"go.qbxhub.com/agentkit-go/core/approval"
	"go.qbxhub.com/agentkit-go/core/conversation"
	"go.qbxhub.com/agentkit-go/core/run"
)

// ---- 运行 ----

type runs struct{ s *Store }

var _ run.LeaseRepository = runs{}

func (r runs) Create(ctx context.Context, v *run.Run) error { return r.create(ctx, v, 0, "0") }

// create 保存新运行；leaseUntil 是 SQL 表达式。
func (r runs) create(ctx context.Context, v *run.Run, token int64, leaseUntil string) error {
	data, err := encode(v)
	if err != nil {
		return wrap("create run", err)
	}
	n, err := r.s.writeOne(ctx, `INSERT INTO {{prefix}}runs
		(id, parent_id, root_id, session_id, agent_name, status, version, data, created_at, updated_at, lease_token, lease_until)
		VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, `+leaseUntil+`) ON CONFLICT (id) DO NOTHING`,
		v.ID, v.ParentID, v.RootID, v.SessionID, v.AgentName, string(v.Status), v.Version, data, micros(v.CreatedAt), micros(v.UpdatedAt), token)
	if err == nil && n == 0 {
		return run.ErrAlreadyExists
	}
	return wrap("create run", err)
}

func (r runs) Get(ctx context.Context, id string) (*run.Run, error) {
	var data string
	err := r.s.db.QueryRowContext(ctx, r.s.q(`SELECT data FROM {{prefix}}runs WHERE id = ?`), id).Scan(&data)
	if errors.Is(err, sql.ErrNoRows) {
		return nil, run.ErrNotFound
	}
	if err != nil {
		return nil, wrap("get run", err)
	}
	v, err := decode[run.Run](data)
	return v, wrap("get run", err)
}

func (r runs) Save(ctx context.Context, v *run.Run, expectedVersion int64) error {
	data, err := encode(v)
	if err != nil {
		return wrap("save run", err)
	}
	n, err := r.s.writeOne(ctx, `UPDATE {{prefix}}runs SET status = ?, version = ?, data = ?, updated_at = ?
		WHERE id = ? AND version = ?`,
		string(v.Status), v.Version, data, micros(v.UpdatedAt), v.ID, expectedVersion)
	if err == nil && n == 0 {
		return r.s.casMiss(ctx, "runs", v.ID, run.ErrNotFound, run.ErrVersionConflict)
	}
	return wrap("save run", err)
}

// ClaimForResume 先读后写：版本号相同意味着内容未变，由 Save 的 CAS 保证只有一个调用者成功。
func (r runs) ClaimForResume(ctx context.Context, id string, expectedVersion int64) (*run.Run, error) {
	v, err := r.Get(ctx, id)
	if err != nil {
		return nil, err
	}
	if v.Version != expectedVersion || v.Status != run.StatusWaiting {
		return nil, run.ErrVersionConflict
	}
	if err := v.TransitionTo(run.StatusRunning, time.Now()); err != nil {
		return nil, err
	}
	if err := r.Save(ctx, v, expectedVersion); err != nil {
		return nil, err
	}
	return v, nil
}

// ---- 审批 ----

type approvals struct{ s *Store }

var _ approval.Repository = approvals{}

func (r approvals) Create(ctx context.Context, v *approval.Approval) error {
	data, err := encode(v)
	if err != nil {
		return wrap("create approval", err)
	}
	n, err := r.s.writeOne(ctx, `INSERT INTO {{prefix}}approvals
		(id, run_id, root_run_id, status, version, data, created_at, expires_at)
		VALUES (?, ?, ?, ?, ?, ?, ?, ?) ON CONFLICT (id) DO NOTHING`,
		v.ID, v.RunID, v.RootRunID, string(v.Status), v.Version, data, micros(v.CreatedAt), micros(v.ExpiresAt))
	if err == nil && n == 0 {
		return approval.ErrAlreadyExists
	}
	return wrap("create approval", err)
}

func (r approvals) Get(ctx context.Context, id string) (*approval.Approval, error) {
	var data string
	err := r.s.db.QueryRowContext(ctx, r.s.q(`SELECT data FROM {{prefix}}approvals WHERE id = ?`), id).Scan(&data)
	if errors.Is(err, sql.ErrNoRows) {
		return nil, approval.ErrNotFound
	}
	if err != nil {
		return nil, wrap("get approval", err)
	}
	v, err := decode[approval.Approval](data)
	return v, wrap("get approval", err)
}

func (r approvals) ListByRun(ctx context.Context, runID string) ([]*approval.Approval, error) {
	rows, err := r.s.db.QueryContext(ctx, r.s.q(`SELECT data FROM {{prefix}}approvals WHERE run_id = ? OR root_run_id = ?`), runID, runID)
	if err != nil {
		return nil, wrap("list approvals", err)
	}
	defer rows.Close()
	var out []*approval.Approval
	for rows.Next() {
		var data string
		if err := rows.Scan(&data); err != nil {
			return nil, wrap("list approvals", err)
		}
		v, err := decode[approval.Approval](data)
		if err != nil {
			return nil, wrap("list approvals", err)
		}
		out = append(out, v)
	}
	// 时间列只精确到微秒，按原始时间排序。
	slices.SortFunc(out, func(a, b *approval.Approval) int {
		return cmp.Or(a.CreatedAt.Compare(b.CreatedAt), cmp.Compare(a.ID, b.ID))
	})
	return out, wrap("list approvals", rows.Err())
}

func (r approvals) Save(ctx context.Context, v *approval.Approval, expectedVersion int64) error {
	data, err := encode(v)
	if err != nil {
		return wrap("save approval", err)
	}
	n, err := r.s.writeOne(ctx, `UPDATE {{prefix}}approvals SET status = ?, version = ?, data = ?, expires_at = ?
		WHERE id = ? AND version = ?`,
		string(v.Status), v.Version, data, micros(v.ExpiresAt), v.ID, expectedVersion)
	if err == nil && n == 0 {
		return r.s.casMiss(ctx, "approvals", v.ID, approval.ErrNotFound, approval.ErrVersionConflict)
	}
	return wrap("save approval", err)
}

// ---- 会话 ----

// sessions 把会话头与轮次分表保存：轮次只追加，保存时只写新增的部分。
type sessions struct{ s *Store }

var _ conversation.SessionRepository = sessions{}

func (r sessions) Create(ctx context.Context, v *conversation.Session) error {
	turns, err := encodeTurns(v.Turns, 0)
	if err != nil {
		return wrap("create session", err)
	}
	now := time.Now().UnixMicro()
	err = r.s.write(ctx, func(tx *sql.Tx) error {
		res, err := tx.ExecContext(ctx, r.s.q(`INSERT INTO {{prefix}}sessions
			(id, version, turn_count, summary, summary_cursor, waiting_run_id, created_at, updated_at)
			VALUES (?, ?, ?, ?, ?, ?, ?, ?) ON CONFLICT (id) DO NOTHING`),
			v.ID, v.Version, len(v.Turns), encodeText(v.Summary), v.SummaryCursor, v.WaitingRunID, now, now)
		if err != nil {
			return err
		}
		if n, err := res.RowsAffected(); err != nil || n == 0 {
			return cmp.Or(err, conversation.ErrSessionExists)
		}
		return r.insertTurns(ctx, tx, v.ID, turns, now)
	})
	if errors.Is(err, conversation.ErrSessionExists) {
		return conversation.ErrSessionExists
	}
	return wrap("create session", err)
}

func (r sessions) Get(ctx context.Context, id string) (*conversation.Session, error) {
	v := &conversation.Session{ID: id}
	var count int
	var summary string
	err := r.s.db.QueryRowContext(ctx, r.s.q(`SELECT version, turn_count, summary, summary_cursor, waiting_run_id
		FROM {{prefix}}sessions WHERE id = ?`), id).
		Scan(&v.Version, &count, &summary, &v.SummaryCursor, &v.WaitingRunID)
	if errors.Is(err, sql.ErrNoRows) {
		return nil, conversation.ErrSessionNotFound
	}
	if err != nil {
		return nil, wrap("get session", err)
	}
	if v.Summary, err = decodeText(summary); err != nil {
		return nil, wrap("get session", err)
	}
	// 两次查询之间可能有新轮次写入：只取 turn_count 以内的，与读到的版本保持一致。
	rows, err := r.s.db.QueryContext(ctx, r.s.q(`SELECT data FROM {{prefix}}session_turns
		WHERE session_id = ? AND idx < ? ORDER BY idx`), id, count)
	if err != nil {
		return nil, wrap("get session", err)
	}
	defer rows.Close()
	for rows.Next() {
		var data string
		if err := rows.Scan(&data); err != nil {
			return nil, wrap("get session", err)
		}
		t, err := decode[conversation.Turn](data)
		if err != nil {
			return nil, wrap("get session", err)
		}
		v.Turns = append(v.Turns, *t)
	}
	if err := rows.Err(); err != nil {
		return nil, wrap("get session", err)
	}
	if len(v.Turns) != count {
		return nil, fmt.Errorf("sqlstore: session %s has %d turns stored, want %d", id, len(v.Turns), count)
	}
	return v, nil
}

func (r sessions) Save(ctx context.Context, v *conversation.Session, expectedVersion int64) error {
	now := time.Now().UnixMicro()
	hit := false
	err := r.s.write(ctx, func(tx *sql.Tx) error {
		// 先更新会话头：校验版本并锁住该行，之后读到的轮次数不会再变。
		res, err := tx.ExecContext(ctx, r.s.q(`UPDATE {{prefix}}sessions
			SET version = ?, summary = ?, summary_cursor = ?, waiting_run_id = ?, updated_at = ?
			WHERE id = ? AND version = ?`),
			v.Version, encodeText(v.Summary), v.SummaryCursor, v.WaitingRunID, now, v.ID, expectedVersion)
		if err != nil {
			return err
		}
		if n, err := res.RowsAffected(); err != nil || n == 0 {
			return err
		}
		hit = true
		var stored int
		if err := tx.QueryRowContext(ctx, r.s.q(`SELECT turn_count FROM {{prefix}}sessions WHERE id = ?`), v.ID).Scan(&stored); err != nil {
			return err
		}
		if len(v.Turns) < stored {
			return fmt.Errorf("session has %d turns, %d already stored: turns are append-only", len(v.Turns), stored)
		}
		if len(v.Turns) == stored {
			return nil
		}
		turns, err := encodeTurns(v.Turns, stored)
		if err != nil {
			return err
		}
		if err := r.insertTurns(ctx, tx, v.ID, turns, now); err != nil {
			return err
		}
		_, err = tx.ExecContext(ctx, r.s.q(`UPDATE {{prefix}}sessions SET turn_count = ? WHERE id = ?`), len(v.Turns), v.ID)
		return err
	})
	if err == nil && !hit {
		return r.s.casMiss(ctx, "sessions", v.ID, conversation.ErrSessionNotFound, conversation.ErrVersionConflict)
	}
	return wrap("save session", err)
}

type turnRow struct {
	idx         int
	runID, data string
}

func encodeTurns(turns []conversation.Turn, from int) ([]turnRow, error) {
	var out []turnRow
	for i := from; i < len(turns); i++ {
		data, err := encode(turns[i])
		if err != nil {
			return nil, err
		}
		out = append(out, turnRow{i, turns[i].RunID, data})
	}
	return out, nil
}

func (r sessions) insertTurns(ctx context.Context, tx *sql.Tx, id string, turns []turnRow, now int64) error {
	for _, t := range turns {
		if _, err := tx.ExecContext(ctx, r.s.q(`INSERT INTO {{prefix}}session_turns (session_id, idx, run_id, data, created_at)
			VALUES (?, ?, ?, ?, ?)`), id, t.idx, t.runID, t.data, now); err != nil {
			return err
		}
	}
	return nil
}

// 摘要是模型生成的任意文本，可能含 PostgreSQL text 不接受的 NUL，按 JSON 字符串保存。
func encodeText(s string) string {
	b, _ := encode(s) // 字符串总能编码
	return b
}

func decodeText(data string) (string, error) {
	v, err := decode[string](data)
	if err != nil {
		return "", err
	}
	return *v, nil
}
