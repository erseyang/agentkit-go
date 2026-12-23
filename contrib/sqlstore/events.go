package sqlstore

import (
	"context"
	"database/sql"
	"errors"
	"sync"
	"time"

	"go.qbxhub.com/agentkit-go/core/run"
)

type events struct{ s *Store }

var _ run.FencedEventSink = events{}

// 序号取自 event_streams 中该运行的计数器，与事件在同一事务内写入：回滚时计数一并撤销，
// 不留空洞；行锁（SQLite 为库级写锁）持有到提交，因此读取者看到 n 时，n 之前的都已可见。
//
// fence 是见过的最大租约令牌；带有更小令牌的写入不返回行，也不分配序号。
const nextSeq = `INSERT INTO {{prefix}}event_streams AS cur (run_id, last_seq, ended_at, deltas_pruned, fence) VALUES (?, 1, ?, 0, ?)
	ON CONFLICT (run_id) DO UPDATE SET
		last_seq = cur.last_seq + 1,
		ended_at = CASE WHEN cur.ended_at > 0 THEN cur.ended_at ELSE excluded.ended_at END,
		fence = CASE WHEN excluded.fence > cur.fence THEN excluded.fence ELSE cur.fence END
	WHERE excluded.fence = 0 OR excluded.fence >= cur.fence
	RETURNING last_seq`

func (e events) Append(ctx context.Context, ev run.Event) (run.Event, error) {
	return e.append(ctx, ev, 0)
}

func (e events) AppendFenced(ctx context.Context, ev run.Event, token int64) (run.Event, error) {
	return e.append(ctx, ev, token)
}

// append 写入事件；token 为 0 表示不检查租约。
func (e events) append(ctx context.Context, ev run.Event, token int64) (run.Event, error) {
	ev.Seq = 0 // 以 seq 列为准
	data, err := encode(ev)
	if err != nil {
		return ev, wrap("append event", err)
	}
	now := time.Now().UnixMicro()
	var endedAt int64
	if ev.Type.Ends() && ev.Type != run.EventRunWaiting {
		endedAt = now
	}
	var seq int64
	if e.s.dialect == Postgres {
		// 单条语句完成，只需一次往返。
		err = e.s.db.QueryRowContext(ctx, e.s.q(`WITH s AS (`+nextSeq+`)
			INSERT INTO {{prefix}}events (run_id, seq, type, data, created_at)
			SELECT ?::text, s.last_seq, ?::text, ?::text, ?::bigint FROM s RETURNING seq`),
			ev.RunID, endedAt, token, ev.RunID, string(ev.Type), data, now).Scan(&seq)
	} else {
		err = e.s.write(ctx, func(tx *sql.Tx) error {
			if err := tx.QueryRowContext(ctx, e.s.q(nextSeq), ev.RunID, endedAt, token).Scan(&seq); err != nil {
				return err
			}
			_, err := tx.ExecContext(ctx, e.s.q(`INSERT INTO {{prefix}}events (run_id, seq, type, data, created_at) VALUES (?, ?, ?, ?, ?)`),
				ev.RunID, seq, string(ev.Type), data, now)
			return err
		})
	}
	if errors.Is(err, sql.ErrNoRows) {
		return ev, run.ErrLeaseLost
	}
	if err != nil {
		return ev, wrap("append event", err)
	}
	ev.Seq = uint64(seq)
	e.s.hub.notify(ev.RunID)
	return ev, nil
}

func (e events) Read(ctx context.Context, runID string, afterSeq uint64, limit int) ([]run.Event, error) {
	query := `SELECT seq, data FROM {{prefix}}events WHERE run_id = ? AND seq > ? ORDER BY seq`
	args := []any{runID, int64(afterSeq)}
	if limit > 0 {
		query += ` LIMIT ?`
		args = append(args, limit)
	}
	rows, err := e.s.db.QueryContext(ctx, e.s.q(query), args...)
	if err != nil {
		return nil, wrap("read events", err)
	}
	defer rows.Close()
	var out []run.Event
	for rows.Next() {
		var seq int64
		var data string
		if err := rows.Scan(&seq, &data); err != nil {
			return nil, wrap("read events", err)
		}
		ev, err := decode[run.Event](data)
		if err != nil {
			return nil, wrap("read events", err)
		}
		ev.Seq = uint64(seq)
		out = append(out, *ev)
	}
	return out, wrap("read events", rows.Err())
}

// Wait 在本 Store 写入时立即被唤醒，其他进程（或其他 Store）的写入靠轮询发现。
func (e events) Wait(ctx context.Context, runID string, afterSeq uint64) error {
	timer := time.NewTimer(e.s.poll)
	defer timer.Stop()
	for {
		// 先登记再查询，避免漏掉两者之间的写入。
		woken, leave := e.s.hub.join(runID)
		var last int64
		err := e.s.db.QueryRowContext(ctx, e.s.q(`SELECT last_seq FROM {{prefix}}event_streams WHERE run_id = ?`), runID).Scan(&last)
		if err != nil && !errors.Is(err, sql.ErrNoRows) {
			leave()
			if ctx.Err() != nil {
				return ctx.Err()
			}
			return wrap("wait for events", err)
		}
		if uint64(last) > afterSeq {
			leave()
			return nil
		}
		timer.Reset(e.s.poll)
		select {
		case <-woken:
		case <-timer.C:
		case <-ctx.Done():
			leave()
			return ctx.Err()
		}
		leave()
	}
}

// hub 在进程内通知等待某个运行的读取者。零值可用。
type hub struct {
	mu   sync.Mutex
	runs map[string]*topic
}

type topic struct {
	ch      chan struct{} // 有新事件时关闭
	waiters int
}

func (h *hub) join(runID string) (<-chan struct{}, func()) {
	h.mu.Lock()
	defer h.mu.Unlock()
	t := h.runs[runID]
	if t == nil {
		t = &topic{ch: make(chan struct{})}
		if h.runs == nil {
			h.runs = map[string]*topic{}
		}
		h.runs[runID] = t
	}
	t.waiters++
	return t.ch, func() {
		h.mu.Lock()
		defer h.mu.Unlock()
		if t.waiters--; t.waiters == 0 && h.runs[runID] == t {
			delete(h.runs, runID)
		}
	}
}

func (h *hub) notify(runID string) {
	h.mu.Lock()
	defer h.mu.Unlock()
	if t := h.runs[runID]; t != nil {
		close(t.ch)
		delete(h.runs, runID)
	}
}

const (
	pruneRuns   = 100  // 每次取出的运行数
	pruneEvents = 1000 // 每个事务最多删除的事件数，避免长时间占用写锁
)

// PruneDeltas 删除在 endedBefore 之前结束的运行的 text_delta / reasoning_delta 事件，
// 返回删除的条数。其他事件（含带完整回复的终态事件）与序号都保留，因此清理后读到的序号
// 会有间隔，但仍可正常续读。
//
// 未结束与挂起等待审批的运行不受影响；进程崩溃的运行要先由
// Agent.RecoverInterrupted 标为中断，之后才会被清理。
// 分成多个小事务执行，可以随时取消，再次调用会接着清理；多个进程同时调用是安全的。
func (s *Store) PruneDeltas(ctx context.Context, endedBefore time.Time) (int64, error) {
	var total int64
	for {
		ids, err := s.prunable(ctx, endedBefore)
		if err != nil || len(ids) == 0 {
			return total, wrap("prune deltas", err)
		}
		for _, id := range ids {
			for {
				n, err := s.writeOne(ctx, `DELETE FROM {{prefix}}events WHERE run_id = ? AND seq IN (
					SELECT seq FROM {{prefix}}events WHERE run_id = ? AND type IN (?, ?) ORDER BY seq LIMIT ?)`,
					id, id, string(run.EventTextDelta), string(run.EventReasoningDelta), pruneEvents)
				total += n
				if err != nil {
					return total, wrap("prune deltas", err)
				}
				if n < pruneEvents {
					break
				}
			}
			if _, err := s.writeOne(ctx, `UPDATE {{prefix}}event_streams SET deltas_pruned = 1 WHERE run_id = ?`, id); err != nil {
				return total, wrap("prune deltas", err)
			}
		}
	}
}

func (s *Store) prunable(ctx context.Context, before time.Time) ([]string, error) {
	rows, err := s.db.QueryContext(ctx, s.q(`SELECT run_id FROM {{prefix}}event_streams
		WHERE ended_at > 0 AND deltas_pruned = 0 AND ended_at < ? ORDER BY ended_at LIMIT ?`), micros(before), pruneRuns)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var ids []string
	for rows.Next() {
		var id string
		if err := rows.Scan(&id); err != nil {
			return nil, err
		}
		ids = append(ids, id)
	}
	return ids, rows.Err()
}
