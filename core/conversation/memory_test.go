package conversation

import (
	"context"
	"errors"
	"testing"
)

func TestMemorySessionRepository(t *testing.T) {
	ctx := context.Background()
	sr := NewMemorySessionRepository()
	if _, err := sr.Get(ctx, "s"); !errors.Is(err, ErrSessionNotFound) {
		t.Fatal(err)
	}
	s := &Session{ID: "s"}
	_ = sr.Create(ctx, s)
	if err := sr.Create(ctx, s); !errors.Is(err, ErrSessionExists) {
		t.Fatal(err)
	}
	_ = s.AppendTurn(0, Turn{})
	if err := sr.Save(ctx, s, 0); err != nil {
		t.Fatal(err)
	}
	if err := sr.Save(ctx, s, 0); !errors.Is(err, ErrVersionConflict) {
		t.Fatal(err)
	}
}
