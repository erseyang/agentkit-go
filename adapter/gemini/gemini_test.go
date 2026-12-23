package gemini_test

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"math"
	"net/http"
	"net/http/httptest"
	"reflect"
	"strings"
	"testing"
	"time"

	"go.qbxhub.com/agentkit-go/adapter/gemini"
	"go.qbxhub.com/agentkit-go/agenttest"
	"go.qbxhub.com/agentkit-go/core/capability"
	"go.qbxhub.com/agentkit-go/core/conversation"
	"go.qbxhub.com/agentkit-go/port"
)

type recorded struct {
	url    string
	header http.Header
	body   map[string]any
}

func server(t *testing.T, status int, responses ...string) (string, *[]recorded) {
	t.Helper()
	var reqs []recorded
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		b, _ := io.ReadAll(r.Body)
		rec := recorded{url: r.URL.String(), header: r.Header.Clone()}
		_ = json.Unmarshal(b, &rec.body)
		reqs = append(reqs, rec)
		w.WriteHeader(status)
		_, _ = io.WriteString(w, responses[min(len(reqs), len(responses))-1])
	}))
	t.Cleanup(srv.Close)
	return srv.URL, &reqs
}

func stream(events ...string) string { return strings.Join(events, "\n\n") + "\n\n" }

func ok() string { return stream(events(agenttest.TextReply("ok"), "")...) }

func collect(llm port.LLM, msgs ...conversation.Message) (msg conversation.Message, finish string, err error) {
	return collectReq(llm, port.ChatRequest{Messages: msgs})
}

func collectReq(llm port.LLM, req port.ChatRequest) (msg conversation.Message, finish string, err error) {
	msg.Role = conversation.RoleAssistant
	var text string
	for ch, e := range llm.Stream(context.Background(), req) {
		if e != nil {
			err = e
			break
		}
		text += ch.TextDelta
		msg.ToolCalls = append(msg.ToolCalls, ch.ToolCalls...)
		if ch.ProviderMeta != nil {
			msg.ProviderMeta = ch.ProviderMeta
		}
		if ch.FinishReason != "" {
			finish = ch.FinishReason
		}
	}
	if text != "" {
		msg.Parts = []conversation.ContentPart{conversation.TextPart(text)}
	}
	return
}

func user(s string) conversation.Message { return conversation.NewText(conversation.RoleUser, s) }

func wantJSON(t *testing.T, got any, want string) {
	t.Helper()
	var w any
	if err := json.Unmarshal([]byte(want), &w); err != nil {
		t.Fatal(err)
	}
	if !reflect.DeepEqual(got, w) {
		t.Errorf("got  %s\nwant %s", js(got), js(w))
	}
}

func TestRequest(t *testing.T) {
	base, reqs := server(t, 200, ok())
	temp := 0.5
	c := gemini.New(gemini.Config{BaseURL: base + "/", APIKey: "key", Model: "models/gemini-4-hydrogen",
		Thinking: &gemini.Thinking{IncludeThoughts: true, Level: "low"}, Headers: map[string]string{"X-Extra": "1"}})
	_, _, err := collectReq(c, port.ChatRequest{
		Messages: []conversation.Message{
			conversation.NewText(conversation.RoleSystem, "sys"),
			{Role: conversation.RoleUser, Parts: []conversation.ContentPart{
				conversation.TextPart("看图"),
				{Type: conversation.PartImage, URL: "https://example.com/a.JPG?x=1"},
				{Type: conversation.PartImage, Data: []byte{1, 2, 3}, MIMEType: "image/webp"},
			}},
		},
		Tools:          []capability.ToolSpec{{Name: "f", Description: "d", Parameters: json.RawMessage(`{"type":"object"}`)}},
		ResponseFormat: &port.ResponseFormat{Name: "x", Schema: json.RawMessage(`{"type":"object"}`)},
		Temperature:    &temp, MaxTokens: 99,
	})
	if err != nil {
		t.Fatal(err)
	}
	r := (*reqs)[0]
	if r.url != "/models/gemini-4-hydrogen:streamGenerateContent?alt=sse" || r.header.Get("x-goog-api-key") != "key" || r.header.Get("X-Extra") != "1" {
		t.Errorf("url = %s, headers = %v", r.url, r.header)
	}
	wantJSON(t, r.body, `{
		"systemInstruction": {"parts": [{"text": "sys"}]},
		"contents": [{"role": "user", "parts": [
			{"text": "看图"},
			{"fileData": {"mimeType": "image/jpeg", "fileUri": "https://example.com/a.JPG?x=1"}},
			{"inlineData": {"mimeType": "image/webp", "data": "AQID"}}
		]}],
		"tools": [{"functionDeclarations": [{"name": "f", "description": "d", "parametersJsonSchema": {"type": "object"}}]}],
		"generationConfig": {
			"temperature": 0.5, "maxOutputTokens": 99,
			"thinkingConfig": {"includeThoughts": true, "thinkingLevel": "low"},
			"responseFormat": {"text": {"mimeType": "APPLICATION_JSON", "schema": {"type": "object"}}}
		}
	}`)
}

// 带签名的文本（包括空文本）不与其他文本合并，按原位置回传。
func TestTextSignatureRoundTrip(t *testing.T) {
	base, reqs := server(t, 200, stream(
		partEvent(`{"text":"思考","thought":true}`),
		partEvent(`{"text":"甲"}`), partEvent(`{"text":"乙"}`),
		partEvent(`{"text":"丙","thoughtSignature":"S1"}`),
		partEvent(`{"text":"","thoughtSignature":"S2"}`),
		`data: {"candidates":[{"finishReason":"STOP"}]}`,
	), ok())
	c := gemini.New(gemini.Config{BaseURL: base, Model: "gemini-4-neon"})
	msg, _, err := collect(c, user("q"))
	if err != nil || msg.Text() != "甲乙丙" {
		t.Fatalf("text = %q, err = %v", msg.Text(), err)
	}
	if _, _, err := collect(c, user("q"), msg, user("q2")); err != nil {
		t.Fatal(err)
	}
	wantJSON(t, (*reqs)[1].body["contents"].([]any)[1], `{"role": "model", "parts": [
		{"text": "甲乙"}, {"text": "丙", "thoughtSignature": "S1"}, {"text": "", "thoughtSignature": "S2"}]}`)

	msg.Parts = []conversation.ContentPart{conversation.TextPart("已脱敏")} // 正文被改写：签名不再适用
	if _, _, err := collect(c, user("q"), msg, user("q2")); err != nil {
		t.Fatal(err)
	}
	wantJSON(t, (*reqs)[2].body["contents"].([]any)[1], `{"role": "model", "parts": [{"text": "已脱敏"}]}`)
}

// 其他厂商产生的调用没有签名：新模型使用官方占位签名，且只加在第一个调用上；旧模型不加。
func TestForeignCallsUseSkipSignature(t *testing.T) {
	history := []conversation.Message{
		user("q"),
		{Role: conversation.RoleAssistant, ToolCalls: []conversation.ToolCall{agenttest.Call("a", "f", `{"x":1}`), agenttest.Call("b", "g", `{}`)}},
		conversation.NewToolResult("a", "", `{"v":1}`),
		conversation.NewToolResult("b", "g", "[1]"),
		user("next"),
	}
	base, reqs := server(t, 200, ok())
	for _, model := range []string{"gemini-4-neon", "gemini-2.5-flash"} {
		if _, _, err := collect(gemini.New(gemini.Config{BaseURL: base, Model: model}), history...); err != nil {
			t.Fatal(err)
		}
	}
	const rest = `{"role": "user", "parts": [
			{"functionResponse": {"name": "f", "response": {"v": 1}}},
			{"functionResponse": {"name": "g", "response": {"output": "[1]"}}}]},
		{"role": "user", "parts": [{"text": "next"}]}`
	wantJSON(t, (*reqs)[0].body["contents"], `[{"role": "user", "parts": [{"text": "q"}]},
		{"role": "model", "parts": [
			{"functionCall": {"name": "f", "args": {"x": 1}}, "thoughtSignature": "skip_thought_signature_validator"},
			{"functionCall": {"name": "g", "args": {}}}]}, `+rest+`]`)
	wantJSON(t, (*reqs)[1].body["contents"], `[{"role": "user", "parts": [{"text": "q"}]},
		{"role": "model", "parts": [
			{"functionCall": {"name": "f", "args": {"x": 1}}},
			{"functionCall": {"name": "g", "args": {}}}]}, `+rest+`]`)
}

// 旧模型不返回调用 ID：生成的 ID 必须唯一，且不发送给服务端。
func TestGeneratedCallIDs(t *testing.T) {
	call := partEvent(`{"functionCall":{"name":"f","args":{}}}`)
	base, reqs := server(t, 200, stream(call, call, `data: {"candidates":[{"finishReason":"STOP"}]}`), ok())
	c := gemini.New(gemini.Config{BaseURL: base, Model: "gemini-2.5-flash"})
	msg, finish, err := collect(c, user("q"))
	if err != nil || finish != port.FinishToolCalls || len(msg.ToolCalls) != 2 {
		t.Fatalf("finish = %q, calls = %v, err = %v", finish, msg.ToolCalls, err)
	}
	a, b := msg.ToolCalls[0].ID, msg.ToolCalls[1].ID
	if a == "" || a == b {
		t.Errorf("ids = %q, %q", a, b)
	}
	if _, _, err := collect(c, user("q"), msg, conversation.NewToolResult(a, "f", "1"), conversation.NewToolResult(b, "f", "2")); err != nil {
		t.Fatal(err)
	}
	if strings.Contains(js((*reqs)[1].body), a) {
		t.Errorf("generated id was sent: %s", js((*reqs)[1].body))
	}
}

func TestFinishReasons(t *testing.T) {
	call := partEvent(`{"functionCall":{"name":"f","args":{}}}`)
	fin := func(r string) string { return `data: {"candidates":[{"finishReason":"` + r + `"}]}` }
	for _, tt := range []struct {
		name, body, finish string
		kind               port.ErrorKind
	}{
		{"length", stream(partEvent(`{"text":"x"}`), fin("MAX_TOKENS")), port.FinishLength, ""},
		{"safety", stream(fin("SAFETY")), port.FinishContentFilter, ""},
		{"blocked prompt", stream(`data: {"promptFeedback":{"blockReason":"SAFETY"}}`), port.FinishContentFilter, ""},
		{"cut during calls", stream(call, fin("MAX_TOKENS")), port.FinishLength, port.ErrorBadRequest},
		{"malformed call", stream(fin("MALFORMED_FUNCTION_CALL")), "malformed_function_call", port.ErrorServer},
	} {
		base, _ := server(t, 200, tt.body)
		msg, finish, err := collect(gemini.New(gemini.Config{BaseURL: base, Model: "m"}), user("q"))
		if finish != tt.finish || len(msg.ToolCalls) != 0 {
			t.Errorf("%s: finish = %q, calls = %v", tt.name, finish, msg.ToolCalls)
		}
		if tt.kind == "" && err != nil || tt.kind != "" && !errors.Is(err, tt.kind) {
			t.Errorf("%s: err = %v, want %q", tt.name, err, tt.kind)
		}
	}
}

func TestErrorDetails(t *testing.T) {
	for _, tt := range []struct {
		status int
		body   string
		kind   port.ErrorKind
		after  time.Duration
	}{
		{400, `{"error":{"code":400,"message":"API key not valid.","status":"INVALID_ARGUMENT","details":[{"@type":"type.googleapis.com/google.rpc.ErrorInfo","reason":"API_KEY_INVALID"}]}}`, port.ErrorAuth, 0},
		{429, `{"error":{"code":429,"message":"quota","status":"RESOURCE_EXHAUSTED","details":[{"@type":"type.googleapis.com/google.rpc.RetryInfo","retryDelay":"34.5s"}]}}`, port.ErrorRateLimited, 34500 * time.Millisecond},
		{400, errorBody(400, "INVALID_ARGUMENT", "The input token count (9) exceeds the maximum number of tokens allowed (8)."), port.ErrorContextLength, 0},
	} {
		base, _ := server(t, tt.status, tt.body)
		_, _, err := collect(gemini.New(gemini.Config{BaseURL: base, Model: "m"}), user("q"))
		var pe *port.ProviderError
		if !errors.As(err, &pe) || pe.Kind != tt.kind || pe.RetryAfter != tt.after {
			t.Errorf("err = %#v, want %s after %s", pe, tt.kind, tt.after)
		}
	}
}

func TestEmbedder(t *testing.T) {
	const two = `{"embeddings":[{"values":[3,4]},{"values":[0,2]}]}`
	base, reqs := server(t, 200, two, `{"embeddings":[{"values":[1,0]}]}`)
	e, err := gemini.NewEmbedder(gemini.EmbedderConfig{BaseURL: base, APIKey: "key", Model: "gemini-embedding-001", Dimensions: 2, BatchSize: 2})
	if err != nil {
		t.Fatal(err)
	}
	vecs, err := e.Embed(context.Background(), []string{"a", "b", "c"}, port.EmbedDocument)
	if err != nil {
		t.Fatal(err)
	}
	if len(vecs) != 3 || math.Abs(float64(vecs[0][0])-0.6) > 1e-6 || vecs[1][1] != 1 || vecs[2][0] != 1 {
		t.Errorf("vecs = %v", vecs)
	}
	r := (*reqs)[0]
	if r.url != "/models/gemini-embedding-001:batchEmbedContents" || r.header.Get("x-goog-api-key") != "key" {
		t.Errorf("url = %s, headers = %v", r.url, r.header)
	}
	wantJSON(t, r.body, `{"requests": [
		{"model": "models/gemini-embedding-001", "content": {"parts": [{"text": "a"}]}, "embedContentConfig": {"taskType": "RETRIEVAL_DOCUMENT", "outputDimensionality": 2}},
		{"model": "models/gemini-embedding-001", "content": {"parts": [{"text": "b"}]}, "embedContentConfig": {"taskType": "RETRIEVAL_DOCUMENT", "outputDimensionality": 2}}]}`)
}

func TestEmbedderPrefixAndErrors(t *testing.T) {
	base, reqs := server(t, 200, `{"embeddings":[{"values":[1,0,0]}]}`)
	e, _ := gemini.NewEmbedder(gemini.EmbedderConfig{BaseURL: base, Model: "models/gemini-embedding-2"})
	for kind, want := range map[port.EmbedKind]string{
		port.EmbedQuery: "task: search result | query: x", port.EmbedDocument: "title: none | text: x", "": "x",
	} {
		*reqs = nil
		if _, err := e.Embed(context.Background(), []string{"x"}, kind); err != nil {
			t.Fatal(err)
		}
		wantJSON(t, (*reqs)[0].body, `{"requests": [{"model": "models/gemini-embedding-2", "content": {"parts": [{"text": `+js(want)+`}]}}]}`)
	}

	wrongDim, _ := gemini.NewEmbedder(gemini.EmbedderConfig{BaseURL: base, Model: "gemini-embedding-2", Dimensions: 2})
	if _, err := wrongDim.Embed(context.Background(), []string{"x"}, port.EmbedQuery); !errors.Is(err, port.ErrorServer) {
		t.Errorf("dimension mismatch: %v", err)
	}
	if _, err := e.Embed(context.Background(), []string{"x", "y"}, port.EmbedQuery); !errors.Is(err, port.ErrorServer) {
		t.Errorf("count mismatch: %v", err)
	}
	base, _ = server(t, 429, errorBody(429, "RESOURCE_EXHAUSTED", "slow"))
	limited, _ := gemini.NewEmbedder(gemini.EmbedderConfig{BaseURL: base, Model: "gemini-embedding-2"})
	if _, err := limited.Embed(context.Background(), []string{"x"}, port.EmbedQuery); !errors.Is(err, port.ErrorRateLimited) {
		t.Errorf("err = %v", err)
	}
	if _, err := gemini.NewEmbedder(gemini.EmbedderConfig{}); err == nil {
		t.Error("model must be required")
	}
}
