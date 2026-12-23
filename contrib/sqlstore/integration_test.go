//go:build integration

package sqlstore

import (
	"database/sql"
	"fmt"
	"os"
	"testing"
	"time"

	_ "github.com/jackc/pgx/v5/stdlib"
)

// 真实 PostgreSQL。配置（可写在仓库根目录 .env，make contrib-integration 会加载）：
//
//	SQLSTORE_POSTGRES_DSN  如 postgres://postgres:agentkit@127.0.0.1:55432/agentkit?sslmode=disable
//
// 本地可用：docker run -d --rm -e POSTGRES_PASSWORD=agentkit -e POSTGRES_DB=agentkit -p 127.0.0.1:55432:5432 postgres:17-alpine
// 在独立的临时 schema 中建表，结束后删除。
func TestIntegrationPostgres(t *testing.T) {
	dsn := os.Getenv("SQLSTORE_POSTGRES_DSN")
	if dsn == "" {
		t.Skip("SQLSTORE_POSTGRES_DSN not set")
	}
	connect := func(t testing.TB) *sql.DB {
		db, err := sql.Open("pgx", dsn)
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { db.Close() })
		return db
	}
	schema := fmt.Sprintf("agentkit_it_%d", time.Now().UnixNano())
	db := connect(t)
	if _, err := db.Exec("CREATE SCHEMA " + schema); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _, _ = db.Exec("DROP SCHEMA " + schema + " CASCADE") })
	prefix := schema + ".kit_"
	migrate(t, db, Postgres, prefix)
	testStore(t, func(t testing.TB) (*Store, *sql.DB) {
		db := connect(t)
		s, err := New(db, Config{Dialect: Postgres, TablePrefix: prefix, PollInterval: testPoll})
		if err != nil {
			t.Fatal(err)
		}
		return s, db
	})
}
