package pgvector

import (
	"database/sql"
	"testing"
)

func TestLiteralAndConfig(t *testing.T) {
	if got := Literal([]float32{1, -0.5, 0.1, 3e-8}); got != "[1,-0.5,0.1,3e-08]" {
		t.Fatalf("literal = %s", got)
	}
	if Literal(nil) != "[]" {
		t.Fatal("empty literal")
	}
	db := &sql.DB{}
	for _, bad := range []string{"chunks; DROP TABLE x", "a-b", "1abc", "a.b.c"} {
		if _, err := New(db, Config{Table: bad}); err == nil {
			t.Errorf("table %q must be rejected", bad)
		}
	}
	s, err := New(db, Config{Table: "kb.chunks"})
	if err != nil || s.indexName("hnsw_idx") != "kb_chunks_hnsw_idx" {
		t.Fatalf("%v %v", err, s)
	}
	if _, err := New(nil, Config{}); err == nil {
		t.Fatal("db required")
	}
}
