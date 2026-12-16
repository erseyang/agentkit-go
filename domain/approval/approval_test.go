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
	if err := r.Decide(Decision{Approve: false, Reason: "no", ModifiedArgs: json.RawMessage(`{"x":1}`)}, now); err != nil {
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
