package llmhttp

import (
	"net/http"
	"testing"
	"time"

	"go.qbxhub.com/agentkit-go/core/conversation"
)

func TestRetryAfter(t *testing.T) {
	now := time.Date(2026, 1, 2, 3, 4, 5, 0, time.UTC)
	for in, want := range map[string]time.Duration{
		"": 0, "7": 7 * time.Second, "1.5": 1500 * time.Millisecond, "-1": 0, "NaN": 0, "soon": 0,
		"Fri, 02 Jan 2026 03:04:35 GMT": 30 * time.Second,
		"Fri, 02 Jan 2026 03:04:00 GMT": 0,
	} {
		h := http.Header{}
		h.Set("Retry-After", in)
		if got := RetryAfter(h, now); got != want {
			t.Errorf("RetryAfter(%q) = %s, want %s", in, got, want)
		}
	}
}

func TestObjectArgs(t *testing.T) {
	for in, want := range map[string]string{
		"": `{}`, "null": `{}`, ` {"a":1} `: `{"a":1}`,
		`[1]`: `{"INVALID_JSON":"[1]"}`, `{"a`: `{"INVALID_JSON":"{\"a"}`,
	} {
		if got := string(ObjectArgs([]byte(in))); got != want {
			t.Errorf("ObjectArgs(%q) = %s, want %s", in, got, want)
		}
	}
}

func TestParseImage(t *testing.T) {
	png := []byte("\x89PNG\r\n\x1a\n")
	for _, tt := range []struct {
		in   conversation.ContentPart
		mime string
		data string
		url  string
		bad  bool
	}{
		{in: conversation.ContentPart{Data: png}, mime: "image/png", data: string(png)},
		{in: conversation.ContentPart{Data: []byte("GIF89a")}, mime: "image/gif", data: "GIF89a"},
		{in: conversation.ContentPart{URL: "data:image/webp;base64,AQID"}, mime: "image/webp", data: "\x01\x02\x03"},
		{in: conversation.ContentPart{URL: "https://x/y"}, url: "https://x/y"},
		{in: conversation.ContentPart{URL: "data:image/png;base64,***"}, bad: true},
		{in: conversation.ContentPart{URL: "data:oops"}, bad: true},
		{bad: true},
	} {
		got, err := ParseImage(tt.in)
		if tt.bad {
			if err == nil {
				t.Errorf("ParseImage(%+v) must fail", tt.in)
			}
			continue
		}
		if err != nil || got.MIMEType != tt.mime || string(got.Data) != tt.data || got.URL != tt.url {
			t.Errorf("ParseImage(%+v) = %+v, %v", tt.in, got, err)
		}
	}
}
