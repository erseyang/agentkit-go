package approval

import (
	"context"
	"errors"
	"testing"
	"time"
)

func TestMemoryRepository(t *testing.T) {
	ctx := context.Background()
	ar := NewMemoryRepository()
	now := time.Now()
	_ = ar.Create(ctx, &Approval{ID: "b", RunID: "child", RootRunID: "root", CreatedAt: now.Add(time.Second)})
	_ = ar.Create(ctx, &Approval{ID: "a", RunID: "root", RootRunID: "root", CreatedAt: now})
	_ = ar.Create(ctx, &Approval{ID: "c", RunID: "other", RootRunID: "other", CreatedAt: now})
	list, _ := ar.ListByRun(ctx, "root")
	if len(list) != 2 || list[0].ID != "a" || list[1].ID != "b" {
		t.Fatalf("ListByRun(root) = %+v", list)
	}
	if list, _ = ar.ListByRun(ctx, "child"); len(list) != 1 {
		t.Fatalf("ListByRun(child) = %+v", list)
	}
	a, _ := ar.Get(ctx, "a")
	a.Version++
	if err := ar.Save(ctx, a, 1); !errors.Is(err, ErrVersionConflict) {
		t.Fatalf("stale save: %v", err)
	}
	if err := ar.Save(ctx, a, 0); err != nil {
		t.Fatal(err)
	}
}
