package conversation

import (
	"encoding/json"
	"errors"
	"reflect"
	"testing"
)

func TestMessageJSONRoundTrip(t *testing.T) {
	msgs := []Message{
		{Role: RoleUser, Parts: []ContentPart{
			TextPart("看看这张图"),
			{Type: PartImage, Data: []byte{0x89, 'P', 'N', 'G'}, MIMEType: "image/png"},
			{Type: PartImage, URL: "https://example.com/a.jpg"},
			{Type: PartAudio, Data: []byte{1, 2}, MIMEType: "audio/wav"},
		}},
		{Role: RoleAssistant,
			ToolCalls: []ToolCall{{ID: "c1", Name: "search", Arguments: json.RawMessage(`{"q":"羊毛衫","limit":5}`)}},
			ProviderMeta: map[string]json.RawMessage{
				"reasoning_content": json.RawMessage(`"先查库存"`),
				"signature":         json.RawMessage(`{"v":1,"sig":"abc"}`),
			}},
		NewToolResult("c1", "search", `{"items":[]}`),
	}
	b, err := json.Marshal(msgs)
	if err != nil {
		t.Fatal(err)
	}
	var got []Message
	if err := json.Unmarshal(b, &got); err != nil {
		t.Fatal(err)
	}
	if !reflect.DeepEqual(msgs, got) {
		t.Fatalf("round trip mismatch:\nwant %+v\n got %+v\njson %s", msgs, got, b)
	}
}

func TestUsage(t *testing.T) {
	u := Usage{PromptTokens: 10, CompletionTokens: 2, CachedTokens: 4, ReasoningTokens: 1}.
		Add(Usage{PromptTokens: 5, CompletionTokens: 3, CachedTokens: 1})
	if u != (Usage{PromptTokens: 15, CompletionTokens: 5, CachedTokens: 5, ReasoningTokens: 1}) || u.Total() != 20 {
		t.Errorf("usage = %+v total %d", u, u.Total())
	}
	b, _ := json.Marshal(u)
	var back Usage
	if err := json.Unmarshal(b, &back); err != nil || back != u {
		t.Errorf("usage round trip = %+v, %v", back, err)
	}
}

func TestSessionAppendTurnOptimisticLock(t *testing.T) {
	s := &Session{ID: "s1"}
	if err := s.AppendTurn(0, Turn{Messages: []Message{NewText(RoleUser, "a")}}); err != nil {
		t.Fatal(err)
	}
	if err := s.AppendTurn(0, Turn{}); !errors.Is(err, ErrVersionConflict) {
		t.Fatalf("stale version err = %v", err)
	}
	if err := s.AppendTurn(1, Turn{Messages: []Message{NewText(RoleAssistant, "b")}}); err != nil {
		t.Fatal(err)
	}
	if s.Version != 2 || s.Turns[1].Index != 1 || len(s.Messages()) != 2 || s.Messages()[1].Text() != "b" {
		t.Errorf("session = %+v", s)
	}
}

func TestSessionWaitingMarker(t *testing.T) {
	s := &Session{ID: "s1"}
	if err := s.MarkWaiting(1, "r1"); !errors.Is(err, ErrVersionConflict) {
		t.Fatalf("stale MarkWaiting: %v", err)
	}
	if err := s.MarkWaiting(0, "r1"); err != nil || s.WaitingRunID != "r1" || s.Version != 1 {
		t.Fatalf("MarkWaiting: %v %+v", err, s)
	}
	if s.ClearWaiting("other") || s.Version != 1 {
		t.Error("ClearWaiting with wrong run changed state")
	}
	if err := s.AppendTurn(1, Turn{RunID: "r1"}); err != nil || s.WaitingRunID != "" || s.Version != 2 {
		t.Fatalf("AppendTurn should clear marker: %v %+v", err, s)
	}
}
