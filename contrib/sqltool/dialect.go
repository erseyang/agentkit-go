package sqltool

import (
	"context"
	"database/sql"
	"fmt"
	"strings"
	"time"
)

// Dialect 封装方言差异：只读事务、语句超时与结果行数上限。
type Dialect interface {
	// Name 是方言名称，写入工具描述供模型参考（如 "PostgreSQL"）。
	Name() string
	// Begin 在 conn 上开启只读事务并设置语句超时。
	Begin(ctx context.Context, conn *sql.Conn, timeout time.Duration) (*sql.Tx, error)
	// Wrap 为查询套上行数上限（以及方言自带的超时提示）。
	Wrap(query string, limit int, timeout time.Duration) string
	// End 在连接归还连接池前恢复会话状态。
	End(ctx context.Context, conn *sql.Conn)
}

func wrapLimit(query string, limit int) string {
	return fmt.Sprintf("SELECT * FROM (\n%s\n) AS agentkit_q LIMIT %d", query, limit)
}

// Postgres 是 PostgreSQL 方言：READ ONLY 事务 + SET LOCAL statement_timeout。
type Postgres struct{}

// Name 实现 Dialect。
func (Postgres) Name() string { return "PostgreSQL" }

// Begin 实现 Dialect。
func (Postgres) Begin(ctx context.Context, conn *sql.Conn, timeout time.Duration) (*sql.Tx, error) {
	tx, err := conn.BeginTx(ctx, &sql.TxOptions{ReadOnly: true})
	if err != nil {
		return nil, err
	}
	if _, err := tx.ExecContext(ctx, fmt.Sprintf("SET LOCAL statement_timeout = %d", timeout.Milliseconds())); err != nil {
		_ = tx.Rollback()
		return nil, err
	}
	return tx, nil
}

// Wrap 实现 Dialect。
func (Postgres) Wrap(query string, limit int, _ time.Duration) string { return wrapLimit(query, limit) }

// End 实现 Dialect。
func (Postgres) End(context.Context, *sql.Conn) {}

// MySQL 是 MySQL 8 方言：START TRANSACTION READ ONLY + MAX_EXECUTION_TIME 优化器提示。
type MySQL struct{}

// Name 实现 Dialect。
func (MySQL) Name() string { return "MySQL" }

// Begin 实现 Dialect。
func (MySQL) Begin(ctx context.Context, conn *sql.Conn, _ time.Duration) (*sql.Tx, error) {
	return conn.BeginTx(ctx, &sql.TxOptions{ReadOnly: true})
}

// Wrap 实现 Dialect。
func (MySQL) Wrap(query string, limit int, timeout time.Duration) string {
	return fmt.Sprintf("SELECT /*+ MAX_EXECUTION_TIME(%d) */ * FROM (\n%s\n) AS agentkit_q LIMIT %d",
		timeout.Milliseconds(), query, limit)
}

// End 实现 Dialect。
func (MySQL) End(context.Context, *sql.Conn) {}

// SQLite 是 SQLite 方言：在连接上开启 PRAGMA query_only，结束时关闭。
// 超时依赖 context 取消（驱动需支持中断）。
type SQLite struct{}

// Name 实现 Dialect。
func (SQLite) Name() string { return "SQLite" }

// Begin 实现 Dialect。
func (SQLite) Begin(ctx context.Context, conn *sql.Conn, _ time.Duration) (*sql.Tx, error) {
	if _, err := conn.ExecContext(ctx, "PRAGMA query_only = ON"); err != nil {
		return nil, err
	}
	return conn.BeginTx(ctx, nil)
}

// Wrap 实现 Dialect。
func (SQLite) Wrap(query string, limit int, _ time.Duration) string { return wrapLimit(query, limit) }

// End 实现 Dialect。
func (SQLite) End(ctx context.Context, conn *sql.Conn) {
	_, _ = conn.ExecContext(context.WithoutCancel(ctx), "PRAGMA query_only = OFF")
}

// trimStatement 去掉首尾空白与结尾分号。
func trimStatement(q string) string {
	q = strings.TrimSpace(q)
	for strings.HasSuffix(q, ";") {
		q = strings.TrimSpace(strings.TrimSuffix(q, ";"))
	}
	return q
}
