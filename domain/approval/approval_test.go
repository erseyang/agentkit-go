package approval

import (
	"encoding/json"
	"errors"
	"testing"
	"time"
)

func TestDecide(t *testing.T) {
	now := time.Now()
	newA := func() *Approval {
		return &Approval{Status: StatusPending, Args: json.RawMessage(`{"amount":100}`), ExpiresAt: now.Add(time.Hour)}
	}

	a := newA()
	if err := a.Decide(Decision{Approve: true, Approver: "boss", ModifiedArgs: json.RawMessage(`{"amount":80}`)}, now); err != nil {
		t.Fatal(err)
	}
	if a.Status != StatusApproved || a.Approver != "boss" || string(a.EffectiveArgs()) != `{"amount":80}` || a.Version != 1 {
		t.Errorf("approved = %+v", a)
	}
	if err := a.Decide(Decision{Approve: false}, now); !errors.Is(err, ErrAlreadyDecided) || a.Status != StatusApproved {
		t.Errorf("second decision: %v", err)
	}

	r := newA()
	if err := r.Decide(Decision{Approve: false, Comment: "no", ModifiedArgs: json.RawMessage(`{"x":1}`)}, now); err != nil {
		t.Fatal(err)
	}
	if r.Status != StatusRejected || string(r.EffectiveArgs()) != `{"amount":100}` {
		t.Errorf("rejected = %+v", r)
	}

	e := newA()
	if err := e.Decide(Decision{Approve: true}, now.Add(2*time.Hour)); !errors.Is(err, ErrExpired) || e.Status != StatusExpired {
		t.Errorf("expired: %v %+v", err, e)
	}
}

func TestExpireAndRecordResult(t *testing.T) {
	now := time.Now()
	a := &Approval{Status: StatusPending, ExpiresAt: now.Add(time.Minute)}
	if a.Expire(now) || a.Decided() {
		t.Fatal("should not expire before TTL")
	}
	if !a.Expire(now.Add(2*time.Minute)) || a.Status != StatusExpired || a.Version != 1 || !a.Decided() {
		t.Fatalf("expire: %+v", a)
	}
	if a.Expire(now.Add(3 * time.Minute)) {
		t.Error("expire twice")
	}

	b := &Approval{Status: StatusPending}
	if err := b.RecordResult("x", false, now); err == nil {
		t.Error("record on pending should fail")
	}
	_ = b.Decide(Decision{Approve: true, ModifiedArgs: json.RawMessage(`{}`)}, now)
	if !b.Modified() {
		t.Error("Modified() = false")
	}
	if err := b.RecordResult("ok", false, now); err != nil || !b.Executed || b.Result != "ok" {
		t.Fatalf("record: %v %+v", err, b)
	}
	if err := b.RecordResult("again", false, now); err == nil {
		t.Error("second record should fail")
	}
}
