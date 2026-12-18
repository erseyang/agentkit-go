// Package pgvector 是基于 PostgreSQL + pgvector 扩展的 knowledge.VectorStore。
//
// 只依赖标准库 database/sql，驱动由调用方注册（推荐 github.com/jackc/pgx/v5/stdlib）。
// 向量以 '[x,y,...]'::vector 文本字面量传递，不需要 pgvector 的 Go 类型库。
//
//	db, _ := sql.Open("pgx", dsn)
//	store, _ := pgvector.New(db, pgvector.Config{Dimensions: 1024})
//	_ = store.CreateSchema(ctx) // 建扩展、表与 HNSW 余弦索引（也可交给迁移工具）
//	retriever := &agentkit.VectorRetriever{Embedder: emb, Store: store}
//
// 元数据存为 jsonb，过滤条件以 metadata @> {...} 匹配（有 GIN 索引）。
// 相似度为余弦相似度（1 - 余弦距离）。
package pgvector

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"regexp"
	"strconv"
	"strings"

	"go.qbxhub.com/agentkit-go/core/knowledge"
)

// Config 是存储配置。
type Config struct {
	// Table 默认 agentkit_chunks，可带 schema 前缀（如 kb.chunks）。
	Table string
	// Dimensions 是向量维度，CreateSchema 建表时使用；写入时校验。
	Dimensions int
	// EfSearch 可选：HNSW 检索的候选数（默认由服务端决定，通常 40）；带过滤条件时适当调大。
	EfSearch int
	// IterativeScan 为 true 时开启 hnsw.iterative_scan = relaxed_order（pgvector 0.8+），
	// 带过滤条件时避免结果不足 TopK。
	IterativeScan bool
}

// Store 实现 knowledge.VectorStore。
type Store struct {
	db  *sql.DB
	cfg Config
}

var _ knowledge.VectorStore = (*Store)(nil)

var identRE = regexp.MustCompile(`^[A-Za-z_][A-Za-z0-9_]*(\.[A-Za-z_][A-Za-z0-9_]*)?$`)

// New 创建存储。
func New(db *sql.DB, cfg Config) (*Store, error) {
	if db == nil {
		return nil, errors.New("pgvector: db is required")
	}
	if cfg.Table == "" {
		cfg.Table = "agentkit_chunks"
	}
	if !identRE.MatchString(cfg.Table) {
		return nil, fmt.Errorf("pgvector: invalid table name %q", cfg.Table)
	}
	return &Store{db: db, cfg: cfg}, nil
}

func (s *Store) indexName(suffix string) string {
	return strings.ReplaceAll(s.cfg.Table, ".", "_") + "_" + suffix
}

// CreateSchema 创建扩展、表与索引（幂等）。需要有创建扩展的权限；生产环境也可以把
// 这些语句放进迁移脚本，只读账号无需调用。
func (s *Store) CreateSchema(ctx context.Context) error {
	if s.cfg.Dimensions <= 0 {
		return errors.New("pgvector: Dimensions is required to create the schema")
	}
	stmts := []string{
		`CREATE EXTENSION IF NOT EXISTS vector`,
		fmt.Sprintf(`CREATE TABLE IF NOT EXISTS %s (
			id         text PRIMARY KEY,
			doc_id     text NOT NULL,
			idx        integer NOT NULL DEFAULT 0,
			title      text NOT NULL DEFAULT '',
			source     text NOT NULL DEFAULT '',
			content    text NOT NULL,
			metadata   jsonb NOT NULL DEFAULT '{}',
			embedding  vector(%d) NOT NULL,
			updated_at timestamptz NOT NULL DEFAULT now()
		)`, s.cfg.Table, s.cfg.Dimensions),
		fmt.Sprintf(`CREATE INDEX IF NOT EXISTS %s ON %s (doc_id)`, s.indexName("doc_idx"), s.cfg.Table),
		fmt.Sprintf(`CREATE INDEX IF NOT EXISTS %s ON %s USING gin (metadata jsonb_path_ops)`, s.indexName("meta_idx"), s.cfg.Table),
		fmt.Sprintf(`CREATE INDEX IF NOT EXISTS %s ON %s USING hnsw (embedding vector_cosine_ops)`, s.indexName("hnsw_idx"), s.cfg.Table),
	}
	for _, q := range stmts {
		if _, err := s.db.ExecContext(ctx, q); err != nil {
			return fmt.Errorf("pgvector: create schema: %w", err)
		}
	}
	return nil
}

// Upsert 实现 knowledge.VectorStore（单事务写入）。
func (s *Store) Upsert(ctx context.Context, chunks []knowledge.Chunk, vectors [][]float32) error {
	if len(chunks) != len(vectors) {
		return errors.New("pgvector: chunks and vectors length mismatch")
	}
	if len(chunks) == 0 {
		return nil
	}
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return fmt.Errorf("pgvector: %w", err)
	}
	defer tx.Rollback()
	q := fmt.Sprintf(`INSERT INTO %s (id, doc_id, idx, title, source, content, metadata, embedding, updated_at)
		VALUES ($1, $2, $3, $4, $5, $6, $7::jsonb, $8::vector, now())
		ON CONFLICT (id) DO UPDATE SET doc_id = EXCLUDED.doc_id, idx = EXCLUDED.idx, title = EXCLUDED.title,
			source = EXCLUDED.source, content = EXCLUDED.content, metadata = EXCLUDED.metadata,
			embedding = EXCLUDED.embedding, updated_at = now()`, s.cfg.Table)
	stmt, err := tx.PrepareContext(ctx, q)
	if err != nil {
		return fmt.Errorf("pgvector: %w", err)
	}
	defer stmt.Close()
	for i, c := range chunks {
		if s.cfg.Dimensions > 0 && len(vectors[i]) != s.cfg.Dimensions {
			return fmt.Errorf("pgvector: chunk %s has %d dimensions, want %d", c.ID, len(vectors[i]), s.cfg.Dimensions)
		}
		meta, err := json.Marshal(metadata(c.Metadata))
		if err != nil {
			return err
		}
		if _, err := stmt.ExecContext(ctx, c.ID, c.DocID, c.Index, c.Title, c.Source, c.Text, string(meta), Literal(vectors[i])); err != nil {
			return fmt.Errorf("pgvector: upsert %s: %w", c.ID, err)
		}
	}
	if err := tx.Commit(); err != nil {
		return fmt.Errorf("pgvector: %w", err)
	}
	return nil
}

func metadata(m map[string]string) map[string]string {
	if m == nil {
		return map[string]string{}
	}
	return m
}

// Search 实现 knowledge.VectorStore。
func (s *Store) Search(ctx context.Context, vector []float32, q knowledge.Query) ([]knowledge.Chunk, error) {
	q = q.Normalize()
	filter, err := json.Marshal(metadata(q.Filter))
	if err != nil {
		return nil, err
	}
	query := fmt.Sprintf(`SELECT id, doc_id, idx, title, source, content, metadata, 1 - (embedding <=> $1::vector) AS score
		FROM %s WHERE metadata @> $2::jsonb ORDER BY embedding <=> $1::vector LIMIT $3`, s.cfg.Table)

	var rows *sql.Rows
	if s.cfg.EfSearch > 0 || s.cfg.IterativeScan {
		// 会话参数用 SET LOCAL 限定在事务内，不污染连接池中的连接。
		tx, err := s.db.BeginTx(ctx, &sql.TxOptions{ReadOnly: true})
		if err != nil {
			return nil, fmt.Errorf("pgvector: %w", err)
		}
		defer tx.Rollback()
		if s.cfg.EfSearch > 0 {
			if _, err := tx.ExecContext(ctx, "SET LOCAL hnsw.ef_search = "+strconv.Itoa(s.cfg.EfSearch)); err != nil {
				return nil, fmt.Errorf("pgvector: %w", err)
			}
		}
		if s.cfg.IterativeScan {
			if _, err := tx.ExecContext(ctx, "SET LOCAL hnsw.iterative_scan = relaxed_order"); err != nil {
				return nil, fmt.Errorf("pgvector: %w", err)
			}
		}
		rows, err = tx.QueryContext(ctx, query, Literal(vector), string(filter), q.TopK)
		if err != nil {
			return nil, fmt.Errorf("pgvector: search: %w", err)
		}
	} else {
		rows, err = s.db.QueryContext(ctx, query, Literal(vector), string(filter), q.TopK)
		if err != nil {
			return nil, fmt.Errorf("pgvector: search: %w", err)
		}
	}
	defer rows.Close()
	var out []knowledge.Chunk
	for rows.Next() {
		var c knowledge.Chunk
		var meta []byte
		if err := rows.Scan(&c.ID, &c.DocID, &c.Index, &c.Title, &c.Source, &c.Text, &meta, &c.Score); err != nil {
			return nil, fmt.Errorf("pgvector: scan: %w", err)
		}
		if len(meta) > 0 {
			if err := json.Unmarshal(meta, &c.Metadata); err != nil {
				return nil, fmt.Errorf("pgvector: decode metadata: %w", err)
			}
		}
		if q.MinScore != 0 && c.Score < q.MinScore {
			continue
		}
		out = append(out, c)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("pgvector: search: %w", err)
	}
	return out, nil
}

// DeleteDocuments 实现 knowledge.VectorStore。
func (s *Store) DeleteDocuments(ctx context.Context, docIDs ...string) error {
	if len(docIDs) == 0 {
		return nil
	}
	ph := make([]string, len(docIDs))
	args := make([]any, len(docIDs))
	for i, id := range docIDs {
		ph[i] = "$" + strconv.Itoa(i+1)
		args[i] = id
	}
	q := fmt.Sprintf(`DELETE FROM %s WHERE doc_id IN (%s)`, s.cfg.Table, strings.Join(ph, ", "))
	if _, err := s.db.ExecContext(ctx, q, args...); err != nil {
		return fmt.Errorf("pgvector: delete: %w", err)
	}
	return nil
}

// Literal 把向量格式化为 pgvector 文本字面量 [x,y,...]。
func Literal(v []float32) string {
	var b strings.Builder
	b.Grow(len(v) * 10)
	b.WriteByte('[')
	for i, x := range v {
		if i > 0 {
			b.WriteByte(',')
		}
		b.WriteString(strconv.FormatFloat(float64(x), 'g', -1, 32))
	}
	b.WriteByte(']')
	return b.String()
}
