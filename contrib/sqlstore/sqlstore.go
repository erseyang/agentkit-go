// Package sqlstore 把运行、审批、会话与事件流保存到 PostgreSQL 或 SQLite，
// 让挂起等待审批的运行在进程重启后可以恢复，并支持多个进程共享。
//
// 只依赖标准库 database/sql，驱动由调用方注册（如 github.com/jackc/pgx/v5/stdlib、
// 无需 cgo 的 modernc.org/sqlite）：
//
//	db, _ := sql.Open("pgx", dsn)
//	store, _ := sqlstore.New(db, sqlstore.Config{Dialect: sqlstore.Postgres})
//	ag, _ := agentkit.New("support", agentkit.WithStores(store.Stores), ...)
//
// 本包不建表：用 Migrations 取得建表语句，纳入自己的迁移。
//
// SQLite 需要 3.35 以上版本，建议开启 WAL，使读取不被写入阻塞。内存数据库的每个连接
// 各自独立，须 SetMaxOpenConns(1)。
package sqlstore

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"strconv"
	"strings"
	"time"

	agentkit "go.qbxhub.com/agentkit-go"
)

const (
	defaultPollInterval = 500 * time.Millisecond
	// sqliteBusyTimeout 是连接没有设置 busy_timeout 时，等待其他进程写锁的时长（毫秒）。
	sqliteBusyTimeout = 5000
)

// Config 是存储配置。
type Config struct {
	Dialect Dialect // 必填
	// TablePrefix 默认 DefaultTablePrefix，须与建表时一致。
	TablePrefix string
	// PollInterval 是等待新事件时检查其他进程写入的间隔，默认 500 毫秒。
	// 同一个 Store 写入的事件会立即唤醒等待者，不受此影响。
	PollInterval time.Duration
}

// Store 是一组共享同一数据库的仓储。并发安全；不会关闭传入的 *sql.DB。
type Store struct {
	// Stores 是完整的四个仓储，直接传给 agentkit.WithStores。
	Stores agentkit.Stores

	db      *sql.DB
	dialect Dialect
	prefix  string
	poll    time.Duration
	writeMu chan struct{} // SQLite 同一时刻只允许一个写事务，在进程内排队比争抢文件锁更快
	hub     hub
}

// New 创建存储。不访问数据库，表须已建好（见 Migrations）。
func New(db *sql.DB, cfg Config) (*Store, error) {
	if db == nil {
		return nil, errors.New("sqlstore: db is required")
	}
	prefix, err := checkPrefix(cfg.Dialect, cfg.TablePrefix)
	if err != nil {
		return nil, err
	}
	if cfg.PollInterval <= 0 {
		cfg.PollInterval = defaultPollInterval
	}
	s := &Store{db: db, dialect: cfg.Dialect, prefix: prefix, poll: cfg.PollInterval, writeMu: make(chan struct{}, 1)}
	s.Stores = agentkit.Stores{Runs: runs{s}, Approvals: approvals{s}, Sessions: sessions{s}, Events: events{s}}
	return s, nil
}

// q 代入表名前缀，并把 ? 占位符改写为方言的形式。语句中不得出现其他用途的 ?。
func (s *Store) q(query string) string {
	query = strings.ReplaceAll(query, "{{prefix}}", s.prefix)
	if s.dialect != Postgres {
		return query
	}
	var b strings.Builder
	n := 0
	for _, r := range query {
		if r == '?' {
			n++
			b.WriteString("$" + strconv.Itoa(n))
			continue
		}
		b.WriteRune(r)
	}
	return b.String()
}

// write 在一个短事务中执行 f。f 的第一条语句必须是写操作：SQLite 的事务若以读开始，
// 升级为写时可能直接失败，而不是等待。
func (s *Store) write(ctx context.Context, f func(tx *sql.Tx) error) error {
	var tx *sql.Tx
	var err error
	if s.dialect == SQLite {
		select {
		case s.writeMu <- struct{}{}:
			defer func() { <-s.writeMu }()
		case <-ctx.Done():
			return ctx.Err()
		}
		conn, err := s.db.Conn(ctx)
		if err != nil {
			return err
		}
		defer conn.Close()
		var timeout int
		if err := conn.QueryRowContext(ctx, "PRAGMA busy_timeout").Scan(&timeout); err != nil {
			return err
		}
		if timeout == 0 {
			if _, err := conn.ExecContext(ctx, fmt.Sprintf("PRAGMA busy_timeout = %d", sqliteBusyTimeout)); err != nil {
				return err
			}
		}
		if tx, err = conn.BeginTx(ctx, nil); err != nil {
			return err
		}
	} else if tx, err = s.db.BeginTx(ctx, nil); err != nil {
		return err
	}
	defer tx.Rollback() //nolint:errcheck // 提交后为空操作
	if err := f(tx); err != nil {
		return err
	}
	return tx.Commit()
}

// writeOne 执行一条写语句，返回影响的行数。
func (s *Store) writeOne(ctx context.Context, query string, args ...any) (n int64, err error) {
	if s.dialect == Postgres { // 单条语句自身就是事务，省去两次往返
		res, err := s.db.ExecContext(ctx, s.q(query), args...)
		if err != nil {
			return 0, err
		}
		return res.RowsAffected()
	}
	err = s.write(ctx, func(tx *sql.Tx) error {
		res, err := tx.ExecContext(ctx, s.q(query), args...)
		if err != nil {
			return err
		}
		n, err = res.RowsAffected()
		return err
	})
	return n, err
}

// writeRow 执行一条带 RETURNING 的写语句并读取返回的一行；没有命中时返回 sql.ErrNoRows。
func (s *Store) writeRow(ctx context.Context, query string, args []any, dest ...any) error {
	if s.dialect == Postgres {
		return s.db.QueryRowContext(ctx, s.q(query), args...).Scan(dest...)
	}
	return s.write(ctx, func(tx *sql.Tx) error {
		return tx.QueryRowContext(ctx, s.q(query), args...).Scan(dest...)
	})
}

// exists 用于在 CAS 未命中时区分“不存在”与“版本冲突”。
func (s *Store) exists(ctx context.Context, table, id string) (bool, error) {
	var one int
	err := s.db.QueryRowContext(ctx, s.q("SELECT 1 FROM {{prefix}}"+table+" WHERE id = ?"), id).Scan(&one)
	if errors.Is(err, sql.ErrNoRows) {
		return false, nil
	}
	return err == nil, err
}

// casMiss 返回 CAS 写入未命中任何行的原因。
func (s *Store) casMiss(ctx context.Context, table, id string, notFound, conflict error) error {
	ok, err := s.exists(ctx, table, id)
	switch {
	case err != nil:
		return wrap(table, err)
	case !ok:
		return notFound
	}
	return conflict
}

func wrap(op string, err error) error {
	if err == nil {
		return nil
	}
	return fmt.Errorf("sqlstore: %s: %w", op, err)
}

func encode(v any) (string, error) {
	b, err := json.Marshal(v)
	return string(b), err
}

func decode[T any](data string) (*T, error) {
	v := new(T)
	if err := json.Unmarshal([]byte(data), v); err != nil {
		return nil, err
	}
	return v, nil
}

func micros(t time.Time) int64 {
	if t.IsZero() {
		return 0
	}
	return t.UnixMicro()
}
