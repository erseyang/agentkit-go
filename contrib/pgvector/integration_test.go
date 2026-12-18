//go:build integration

package pgvector

import (
	"context"
	"database/sql"
	"fmt"
	"os"
	"testing"
	"time"

	_ "github.com/jackc/pgx/v5/stdlib"

	"go.qbxhub.com/agentkit-go/agenttest"
	"go.qbxhub.com/agentkit-go/app/rag"
	"go.qbxhub.com/agentkit-go/core/knowledge"
)

// 真实 PostgreSQL + pgvector。配置（可写在仓库根目录 .env，make contrib-integration 会加载）：
//
//	PGVECTOR_DSN  如 postgres://postgres:agentkit@127.0.0.1:55432/agentkit?sslmode=disable
//
// 本地可用：docker run -d --rm -e POSTGRES_PASSWORD=agentkit -e POSTGRES_DB=agentkit -p 127.0.0.1:55432:5432 pgvector/pgvector:pg17
// 每个用例使用独立的临时表，结束后删除。

func openStore(t *testing.T, dim int, cfg Config) *Store {
	dsn := os.Getenv("PGVECTOR_DSN")
	if dsn == "" {
		t.Skip("PGVECTOR_DSN not set")
	}
	db, err := sql.Open("pgx", dsn)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { db.Close() })
	cfg.Table = fmt.Sprintf("agentkit_it_%d", time.Now().UnixNano())
	cfg.Dimensions = dim
	s, err := New(db, cfg)
	if err != nil {
		t.Fatal(err)
	}
	ctx := context.Background()
	if err := s.CreateSchema(ctx); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _, _ = db.ExecContext(context.Background(), "DROP TABLE IF EXISTS "+cfg.Table) })
	return s
}

func TestIntegrationContract(t *testing.T) {
	agenttest.VectorStoreContract{Store: openStore(t, 8, Config{}), Dim: 8}.Run(t)
}

func TestIntegrationFilteredHNSW(t *testing.T) {
	s := openStore(t, 256, Config{IterativeScan: true, EfSearch: 100})
	ctx := context.Background()
	emb := &agenttest.HashEmbedder{}
	var docs []knowledge.Document
	for i := range 200 {
		tenant := "t1"
		if i%10 == 0 {
			tenant = "t2"
		}
		docs = append(docs, knowledge.Document{ID: fmt.Sprintf("d%03d", i), Text: fmt.Sprintf("第 %d 号文档：退款与发票说明 %d", i, i*7),
			Metadata: map[string]string{"tenant": tenant}})
	}
	ix := &rag.Indexer{Embedder: emb, Store: s}
	if _, err := ix.Index(ctx, docs...); err != nil {
		t.Fatal(err)
	}
	r := &rag.VectorRetriever{Embedder: emb, Store: s}
	got, err := r.Retrieve(ctx, knowledge.Query{Text: "退款与发票说明", TopK: 5, Filter: map[string]string{"tenant": "t2"}})
	if err != nil {
		t.Fatal(err)
	}
	// t2 只占 10%：iterative_scan 保证过滤后仍能拿满 TopK。
	if len(got) != 5 {
		t.Fatalf("filtered HNSW returned %d results", len(got))
	}
	for _, c := range got {
		if c.Metadata["tenant"] != "t2" {
			t.Fatalf("filter leaked: %+v", c)
		}
	}
}
