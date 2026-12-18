// Package sqltool 提供只读多方言 SQL 查询工具（MySQL / PostgreSQL / SQLite），
// 只依赖标准库 database/sql，驱动由调用方注册。
//
// 防线由外到内：
//  1. 数据库只读账号（部署要求，工具无法替代）；
//  2. 只读事务（MySQL READ ONLY / PostgreSQL READ ONLY / SQLite query_only）；
//  3. Guard 词法守卫（默认 BasicGuard，可替换为基于语法树的实现）；
//  4. 强制 LIMIT、语句超时与单元格截断；
//  5. 可选 OnTx 钩子按发起人设置租户（PostgreSQL RLS / MySQL 租户视图）。
//
// 模型只看到前 MaxRows 行；配置 Exporter 时完整结果（至多 Limit 行）导出到对象存储，
// 返回下载地址。查询结果默认标记为不可信数据，防间接 Prompt 注入。
package sqltool

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"time"
	"unicode/utf8"

	agentkit "go.qbxhub.com/agentkit-go"
)

// 默认参数。
const (
	DefaultName         = "sql_query"
	DefaultLimit        = 1000
	DefaultMaxRows      = 50
	DefaultTimeout      = 10 * time.Second
	DefaultMaxCellBytes = 512
)

// Exporter 把完整结果集导出（通常写入对象存储），返回供下游读取的地址（如预签名 URL）。
type Exporter interface {
	Export(ctx context.Context, columns []string, rows [][]any) (url string, err error)
}

// Config 是工具配置。
type Config struct {
	// Dialect 必填：Postgres{}、MySQL{} 或 SQLite{}。
	Dialect Dialect
	// Name / Description 覆盖默认工具名与描述。
	Name        string
	Description string
	// Schema 是可查询的表结构说明，写入工具描述（模型据此编写 SQL）。
	Schema string
	// Guard 为空时使用 BasicGuard。
	Guard Guard
	// Limit 是强制 LIMIT（读取的最大行数）；MaxRows 是返回给模型的行数。
	Limit   int
	MaxRows int
	// Timeout 是单次查询超时。
	Timeout time.Duration
	// MaxCellBytes 是单元格文本的截断长度。
	MaxCellBytes int
	// OnTx 在只读事务开启后、查询前调用，用于按发起人设置租户等会话变量。
	OnTx func(ctx context.Context, tx *sql.Tx, p agentkit.Principal) error
	// Exporter 可选：结果超过 MaxRows 时导出完整结果。
	Exporter Exporter
	// Trusted 为 true 时不把结果标记为不可信数据（仅用于完全受控的内部数据）。
	Trusted bool
}

// Input 是工具参数。
type Input struct {
	SQL string `json:"sql" desc:"单条只读 SELECT / WITH 查询"`
}

// Result 是返回给模型的查询结果。
type Result struct {
	Columns   []string `json:"columns"`
	Rows      [][]any  `json:"rows"`
	RowCount  int      `json:"row_count"`
	Truncated bool     `json:"truncated,omitempty"` // 达到 Limit，可能还有更多行
	Note      string   `json:"note,omitempty"`
	ExportURL string   `json:"export_url,omitempty"`
}

// New 创建只读 SQL 工具。
func New(db *sql.DB, cfg Config) (agentkit.Tool, error) {
	if db == nil || cfg.Dialect == nil {
		return nil, errors.New("sqltool: db and Dialect are required")
	}
	if cfg.Name == "" {
		cfg.Name = DefaultName
	}
	if cfg.Guard == nil {
		cfg.Guard = BasicGuard{}
	}
	if cfg.Limit <= 0 {
		cfg.Limit = DefaultLimit
	}
	if cfg.MaxRows <= 0 {
		cfg.MaxRows = DefaultMaxRows
	}
	cfg.MaxRows = min(cfg.MaxRows, cfg.Limit)
	if cfg.Timeout <= 0 {
		cfg.Timeout = DefaultTimeout
	}
	if cfg.MaxCellBytes <= 0 {
		cfg.MaxCellBytes = DefaultMaxCellBytes
	}
	if cfg.Description == "" {
		cfg.Description = describe(cfg)
	}
	q := &querier{db: db, cfg: cfg}
	opts := []agentkit.ToolOption{agentkit.WithActionKind(agentkit.ActionRead)}
	if !cfg.Trusted {
		opts = append(opts, agentkit.Untrusted())
	}
	return agentkit.NewTool(cfg.Name, cfg.Description, q.query, opts...), nil
}

func describe(cfg Config) string {
	var b strings.Builder
	fmt.Fprintf(&b, "在 %s 数据库上执行只读查询。只允许单条 SELECT / WITH 语句，最多读取 %d 行、返回前 %d 行，超时 %s。",
		cfg.Dialect.Name(), cfg.Limit, cfg.MaxRows, cfg.Timeout)
	b.WriteString("请只选择需要的列，并尽量在 SQL 中完成聚合与过滤。")
	if cfg.Schema != "" {
		b.WriteString("\n\n可用表结构：\n")
		b.WriteString(cfg.Schema)
	}
	return b.String()
}

type querier struct {
	db  *sql.DB
	cfg Config
}

func (q *querier) query(ctx context.Context, in Input) (*Result, error) {
	stmt := trimStatement(in.SQL)
	if stmt == "" {
		return nil, errors.New("sql is empty")
	}
	if err := q.cfg.Guard.Check(stmt); err != nil {
		return nil, err
	}
	ctx, cancel := context.WithTimeout(ctx, q.cfg.Timeout)
	defer cancel()

	conn, err := q.db.Conn(ctx)
	if err != nil {
		return nil, err
	}
	defer conn.Close()
	d := q.cfg.Dialect
	tx, err := d.Begin(ctx, conn, q.cfg.Timeout)
	if err != nil {
		d.End(ctx, conn)
		return nil, fmt.Errorf("begin read-only transaction: %w", err)
	}
	defer func() {
		_ = tx.Rollback() // 只读查询从不提交
		d.End(ctx, conn)
	}()
	if q.cfg.OnTx != nil {
		p, _ := agentkit.PrincipalFrom(ctx)
		if err := q.cfg.OnTx(ctx, tx, p); err != nil {
			return nil, fmt.Errorf("prepare transaction: %w", err)
		}
	}

	rows, err := tx.QueryContext(ctx, d.Wrap(stmt, q.cfg.Limit+1, q.cfg.Timeout))
	if err != nil {
		if errors.Is(ctx.Err(), context.DeadlineExceeded) {
			return nil, fmt.Errorf("query timed out after %s", q.cfg.Timeout)
		}
		return nil, err
	}
	defer rows.Close()
	cols, err := rows.Columns()
	if err != nil {
		return nil, err
	}
	res := &Result{Columns: cols, Rows: [][]any{}}
	var all [][]any
	for rows.Next() {
		if len(all) == q.cfg.Limit {
			res.Truncated = true
			break
		}
		vals := make([]any, len(cols))
		ptrs := make([]any, len(cols))
		for i := range vals {
			ptrs[i] = &vals[i]
		}
		if err := rows.Scan(ptrs...); err != nil {
			return nil, err
		}
		for i, v := range vals {
			vals[i] = q.cell(v)
		}
		all = append(all, vals)
	}
	if err := rows.Err(); err != nil {
		if errors.Is(ctx.Err(), context.DeadlineExceeded) {
			return nil, fmt.Errorf("query timed out after %s", q.cfg.Timeout)
		}
		return nil, err
	}

	res.RowCount = len(all)
	res.Rows = append(res.Rows, all[:min(len(all), q.cfg.MaxRows)]...)
	if len(all) > q.cfg.MaxRows {
		res.Note = fmt.Sprintf("只返回前 %d 行（共读取 %d 行）。如需完整数据请缩小范围或做聚合。", q.cfg.MaxRows, len(all))
		if q.cfg.Exporter != nil {
			url, err := q.cfg.Exporter.Export(ctx, cols, all)
			if err != nil {
				res.Note += " 导出完整结果失败：" + err.Error()
			} else {
				res.ExportURL = url
				res.Note = fmt.Sprintf("只返回前 %d 行；完整结果（%d 行）已导出到 export_url。", q.cfg.MaxRows, len(all))
			}
		}
	}
	if res.Truncated {
		res.Note = strings.TrimSpace(res.Note + fmt.Sprintf(" 结果已达到上限 %d 行，可能还有更多数据。", q.cfg.Limit))
	}
	return res, nil
}

// cell 把驱动返回的值转成可 JSON 序列化的值并截断长文本。
func (q *querier) cell(v any) any {
	switch x := v.(type) {
	case nil, bool, int64, float64:
		return x
	case []byte:
		if !utf8.Valid(x) {
			return fmt.Sprintf("<%d bytes binary>", len(x))
		}
		return q.truncate(string(x))
	case string:
		return q.truncate(x)
	case time.Time:
		return x.Format(time.RFC3339Nano)
	case json.Marshaler:
		return x
	default:
		return q.truncate(fmt.Sprint(x))
	}
}

func (q *querier) truncate(s string) string {
	max := q.cfg.MaxCellBytes
	if len(s) <= max {
		return s
	}
	cut := max
	for cut > 0 && !utf8.RuneStart(s[cut]) {
		cut--
	}
	return s[:cut] + "…"
}
