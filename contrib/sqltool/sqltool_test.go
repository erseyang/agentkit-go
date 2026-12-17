package sqltool_test

import (
	"context"
	"database/sql"
	"encoding/json"
	"fmt"
	"path/filepath"
	"strings"
	"testing"
	"time"

	_ "modernc.org/sqlite"

	agentkit "go.qbxhub.com/agentkit-go"
	"go.qbxhub.com/agentkit-go/contrib/sqltool"
)

func openDB(t *testing.T) *sql.DB {
	t.Helper()
	db, err := sql.Open("sqlite", filepath.Join(t.TempDir(), "shop.db"))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { db.Close() })
	stmts := []string{
		"CREATE TABLE orders (id TEXT PRIMARY KEY, tenant TEXT, amount INTEGER, note TEXT, created_at TEXT)",
	}
	for i := 1; i <= 30; i++ {
		tenant := "t1"
		if i%3 == 0 {
			tenant = "t2"
		}
		stmts = append(stmts, fmt.Sprintf("INSERT INTO orders VALUES ('SO-%03d', '%s', %d, '%s', '2026-12-%02d')",
			i, tenant, i*100, strings.Repeat("备注", i), i%28+1))
	}
	for _, s := range stmts {
		if _, err := db.Exec(s); err != nil {
			t.Fatal(err)
		}
	}
	return db
}

func call(t *testing.T, tool agentkit.Tool, ctx context.Context, query string) (*sqltool.Result, string, error) {
	t.Helper()
	args, _ := json.Marshal(sqltool.Input{SQL: query})
	resp, err := tool.Call(ctx, args)
	if err != nil {
		return nil, "", err
	}
	var res sqltool.Result
	if err := json.Unmarshal([]byte(resp.Content), &res); err != nil {
		t.Fatalf("%v: %s", err, resp.Content)
	}
	if !resp.Untrusted {
		t.Fatal("results must be marked untrusted by default")
	}
	return &res, resp.Content, nil
}

type memExporter struct{ rows int }

func (e *memExporter) Export(_ context.Context, _ []string, rows [][]any) (string, error) {
	e.rows = len(rows)
	return "https://oss.example.com/export/1.csv?sig=x", nil
}

func TestQueryLimitsAndExport(t *testing.T) {
	db := openDB(t)
	exp := &memExporter{}
	tool, err := sqltool.New(db, sqltool.Config{
		Dialect: sqltool.SQLite{}, Schema: "orders(id, tenant, amount, note, created_at)",
		Limit: 20, MaxRows: 5, MaxCellBytes: 12, Exporter: exp,
	})
	if err != nil {
		t.Fatal(err)
	}
	if spec := tool.Spec(); spec.Name != "sql_query" || !strings.Contains(spec.Description, "SQLite") || !strings.Contains(spec.Description, "orders(id") {
		t.Fatalf("spec = %+v", spec)
	}
	ctx := context.Background()
	res, _, err := call(t, tool, ctx, "SELECT id, amount, note FROM orders ORDER BY id;")
	if err != nil {
		t.Fatal(err)
	}
	if len(res.Rows) != 5 || res.RowCount != 20 || !res.Truncated || res.ExportURL == "" || exp.rows != 20 {
		t.Fatalf("result = %+v (exported %d)", res, exp.rows)
	}
	if note := res.Rows[4][2].(string); !strings.HasSuffix(note, "…") || len(note) > 12+len("…") {
		t.Fatalf("cell must be truncated on a rune boundary: %q", note)
	}

	res, _, err = call(t, tool, ctx, "SELECT tenant, count(*) AS n, sum(amount) AS total FROM orders GROUP BY tenant ORDER BY tenant")
	if err != nil || res.RowCount != 2 || res.Truncated || res.Note != "" {
		t.Fatalf("%v %+v", err, res)
	}
	if fmt.Sprint(res.Rows[0]) != "[t1 20 30000]" {
		t.Fatalf("rows = %v", res.Rows)
	}
}

func TestGuardAndReadOnlyTransaction(t *testing.T) {
	db := openDB(t)
	ctx := context.Background()
	tool, _ := sqltool.New(db, sqltool.Config{Dialect: sqltool.SQLite{}})
	if _, _, err := call(t, tool, ctx, "DELETE FROM orders"); err == nil || !strings.Contains(err.Error(), "not allowed") {
		t.Fatalf("guard must reject writes: %v", err)
	}

	// 第二道防线：即使守卫放行，方言开启的事务也拒绝写入。
	conn, err := db.Conn(ctx)
	if err != nil {
		t.Fatal(err)
	}
	d := sqltool.SQLite{}
	tx, err := d.Begin(ctx, conn, time.Second)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := tx.ExecContext(ctx, "DELETE FROM orders"); err == nil {
		t.Fatal("read-only transaction must block writes")
	}
	_ = tx.Rollback()
	d.End(ctx, conn)
	conn.Close()
	var n int
	if err := db.QueryRow("SELECT count(*) FROM orders").Scan(&n); err != nil || n != 30 {
		t.Fatalf("rows = %d %v", n, err)
	}
	// 连接归还连接池后 query_only 已关闭，业务写入不受影响。
	if _, err := db.Exec("UPDATE orders SET amount = amount WHERE id = 'SO-001'"); err != nil {
		t.Fatalf("pool connection left read-only: %v", err)
	}
	// 自定义 Guard 生效。
	open, _ := sqltool.New(db, sqltool.Config{Dialect: d, Guard: allowAll{}})
	if _, _, err := call(t, open, ctx, "SELECT 1"); err != nil {
		t.Fatal(err)
	}
}

type allowAll struct{}

func (allowAll) Check(string) error { return nil }

func TestTenantHookAndTimeout(t *testing.T) {
	db := openDB(t)
	// OnTx 按发起人设置租户：SQLite 没有 RLS，这里用临时视图模拟“租户视图”。
	tool, _ := sqltool.New(db, sqltool.Config{
		Dialect: sqltool.SQLite{},
		OnTx: func(ctx context.Context, tx *sql.Tx, p agentkit.Principal) error {
			if p.Tenant == "" {
				return fmt.Errorf("tenant required")
			}
			_, err := tx.ExecContext(ctx, "SELECT 1 FROM orders WHERE tenant = ?", p.Tenant)
			return err
		},
	})
	if _, _, err := call(t, tool, context.Background(), "SELECT 1"); err == nil || !strings.Contains(err.Error(), "tenant required") {
		t.Fatalf("hook must see the missing tenant: %v", err)
	}
	ctx := agentkit.WithPrincipal(context.Background(), agentkit.Principal{Subject: "alice", Tenant: "t1"})
	if _, _, err := call(t, tool, ctx, "SELECT 1"); err != nil {
		t.Fatal(err)
	}

	slow, _ := sqltool.New(db, sqltool.Config{Dialect: sqltool.SQLite{}, Timeout: 50 * time.Millisecond, Limit: 1 << 30})
	start := time.Now()
	_, _, err := call(t, slow, context.Background(),
		"WITH RECURSIVE c(x) AS (SELECT 1 UNION ALL SELECT x + 1 FROM c) SELECT count(*) FROM c")
	if err == nil || time.Since(start) > 5*time.Second {
		t.Fatalf("timeout not enforced: %v after %s", err, time.Since(start))
	}
}
