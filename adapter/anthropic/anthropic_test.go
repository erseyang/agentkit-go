package anthropic_test

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"reflect"
	"strings"
	"testing"

	agentkit "go.qbxhub.com/agentkit-go"
	"go.qbxhub.com/agentkit-go/adapter/anthropic"
	"go.qbxhub.com/agentkit-go/agenttest"
	"go.qbxhub.com/agentkit-go/core/conversation"
	"go.qbxhub.com/agentkit-go/port"
)

type recorded struct {
	path   string
	header http.Header
	body   map[string]any
}

// server 依次返回各响应：以 "event:" 开头的是事件流，否则作为 400 响应体。
func server(t *testing.T, responses ...string) (string, *[]recorded) {
	t.Helper()
	var reqs []recorded
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		b, _ := io.ReadAll(r.Body)
		rec := recorded{path: r.URL.Path, header: r.Header.Clone()}
		_ = json.Unmarshal(b, &rec.body)
		reqs = append(reqs, rec)
		resp := responses[min(len(reqs), len(responses))-1]
		if !strings.HasPrefix(resp, "event:") {
			w.WriteHeader(http.StatusBadRequest)
		}
		_, _ = io.WriteString(w, resp)
	}))
	t.Cleanup(srv.Close)
	return srv.URL, &reqs
}

func stream(events ...string) string { return strings.Join(events, "\n\n") + "\n\n" }

func ok() string { return stream(events(agenttest.TextReply("ok"), "")...) }

func collect(llm port.LLM, req port.ChatRequest) (msg conversation.Message, finish string, err error) {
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
	base, reqs := server(t, ok())
	temp := 0.5
	c := anthropic.New(anthropic.Config{
		BaseURL: base + "/v1/", APIKey: "key", Model: "claude-opus-5-6", Effort: "high", CacheControl: true,
		Thinking: &anthropic.Thinking{Type: "adaptive", Display: "summarized"},
		Headers:  map[string]string{"X-Extra": "1"},
	})
	_, _, err := collect(c, port.ChatRequest{
		Messages: []conversation.Message{
			conversation.NewText(conversation.RoleSystem, "sys"),
			user("a"), user("b"),
			{Role: conversation.RoleUser, Parts: []conversation.ContentPart{
				{Type: conversation.PartImage, URL: "https://example.com/a.png"},
				{Type: conversation.PartImage, URL: "data:image/webp;base64,AQID"},
			}},
		},
		ResponseFormat: &port.ResponseFormat{Name: "x", Schema: json.RawMessage(`{"type":"object"}`)},
		Temperature:    &temp,
	})
	if err != nil {
		t.Fatal(err)
	}
	r := (*reqs)[0]
	if r.path != "/v1/messages" || r.header.Get("x-api-key") != "key" || r.header.Get("anthropic-version") != "2026-10-21" ||
		r.header.Get("X-Extra") != "1" || r.header.Get("anthropic-beta") != "" {
		t.Errorf("path = %s, headers = %v", r.path, r.header)
	}
	wantJSON(t, r.body, `{
		"model": "claude-opus-5-6", "max_tokens": 32000, "stream": true,
		"system": [{"type": "text", "text": "sys"}],
		"messages": [{"role": "user", "content": [
			{"type": "text", "text": "a"}, {"type": "text", "text": "b"},
			{"type": "image", "source": {"type": "url", "url": "https://example.com/a.png"}},
			{"type": "image", "source": {"type": "base64", "media_type": "image/webp", "data": "AQID"}}
		]}],
		"thinking": {"type": "adaptive", "display": "summarized"},
		"output_config": {"effort": "high", "format": {"type": "json_schema", "schema": {"type": "object"}}},
		"cache_control": {"type": "ephemeral"}
	}`)
}

// 思考块（含空文本与 redacted）与文本、工具调用按原顺序回传；全部工具结果合并在一条消息中且排在最前。
func TestInterleavedThinkingRoundTrip(t *testing.T) {
	first := stream(
		ev("message_start", `,"message":{"usage":{"input_tokens":1,"output_tokens":1}}`),
		ev("content_block_start", `,"index":0,"content_block":{"type":"thinking","thinking":"","signature":""}`),
		ev("content_block_delta", `,"index":0,"delta":{"type":"signature_delta","signature":"S1"}`),
		ev("content_block_start", `,"index":1,"content_block":{"type":"redacted_thinking","data":"R1"}`),
		ev("content_block_start", `,"index":2,"content_block":{"type":"text","text":""}`),
		ev("content_block_delta", `,"index":2,"delta":{"type":"text_delta","text":"文本"}`),
		ev("content_block_start", `,"index":3,"content_block":{"type":"thinking","thinking":"","signature":""}`),
		ev("content_block_delta", `,"index":3,"delta":{"type":"thinking_delta","thinking":"T2"}`),
		ev("content_block_delta", `,"index":3,"delta":{"type":"signature_delta","signature":"S2"}`),
		ev("content_block_start", `,"index":4,"content_block":{"type":"tool_use","id":"t1","name":"f","input":{}}`),
		ev("message_delta", `,"delta":{"stop_reason":"tool_use"},"usage":{"output_tokens":9}`),
		ev("message_stop", ""),
	)
	base, reqs := server(t, first, ok())
	c := anthropic.New(anthropic.Config{BaseURL: base, Model: "m"})
	msg, _, err := collect(c, port.ChatRequest{Messages: []conversation.Message{user("q")}})
	if err != nil {
		t.Fatal(err)
	}
	history := []conversation.Message{user("q"), msg, conversation.NewToolResult("t1", "f", "r"), user("more")}
	if _, _, err := collect(c, port.ChatRequest{Messages: history}); err != nil {
		t.Fatal(err)
	}
	wantJSON(t, (*reqs)[1].body["messages"], `[
		{"role": "user", "content": [{"type": "text", "text": "q"}]},
		{"role": "assistant", "content": [
			{"type": "thinking", "thinking": "", "signature": "S1"},
			{"type": "redacted_thinking", "data": "R1"},
			{"type": "text", "text": "文本"},
			{"type": "thinking", "thinking": "T2", "signature": "S2"},
			{"type": "tool_use", "id": "t1", "name": "f", "input": {}}
		]},
		{"role": "user", "content": [
			{"type": "tool_result", "tool_use_id": "t1", "content": [{"type": "text", "text": "r"}]},
			{"type": "text", "text": "more"}
		]}
	]`)

	// 正文被改写（如脱敏）后，思考内容不再匹配：只发送改写后的正文。
	msg.Parts = []conversation.ContentPart{conversation.TextPart("改写")}
	history[1] = msg
	if _, _, err := collect(c, port.ChatRequest{Messages: history}); err != nil {
		t.Fatal(err)
	}
	wantJSON(t, (*reqs)[2].body["messages"].([]any)[1], `{"role": "assistant", "content": [
		{"type": "text", "text": "改写"}, {"type": "tool_use", "id": "t1", "name": "f", "input": {}}]}`)
}

func thinkingHistory() []conversation.Message {
	return []conversation.Message{user("q"), {
		Role: conversation.RoleAssistant, Parts: []conversation.ContentPart{conversation.TextPart("a")},
		ProviderMeta: map[string]json.RawMessage{anthropic.MetaThinking: json.RawMessage(`{"text_sum":"ca978112ca1bbdca","blocks":[{"type":"thinking","signature":"SIG"},{"type":"text","len":1}]}`)},
	}, user("q2")}
}

const staleMsg = "messages.1.content.0: Invalid `signature` in `thinking` block. The block is bound to a different conversation. Remove the block."

func TestStaleThinkingIsStrippedOnce(t *testing.T) {
	base, reqs := server(t, errorBody("invalid_request_error", staleMsg), ok())
	msg, _, err := collect(anthropic.New(anthropic.Config{BaseURL: base, Model: "m"}), port.ChatRequest{Messages: thinkingHistory()})
	if err != nil || msg.Text() != "ok" {
		t.Fatalf("text = %q, err = %v", msg.Text(), err)
	}
	if !strings.Contains(js((*reqs)[0].body), "SIG") || strings.Contains(js((*reqs)[1].body), "SIG") {
		t.Errorf("requests = %v", *reqs)
	}

	base, reqs = server(t, errorBody("invalid_request_error", staleMsg))
	if _, _, err := collect(anthropic.New(anthropic.Config{BaseURL: base, Model: "m"}), port.ChatRequest{Messages: thinkingHistory()}); !errors.Is(err, port.ErrorBadRequest) || len(*reqs) != 2 {
		t.Errorf("err = %v after %d requests, want one retry only", err, len(*reqs))
	}
}

func TestDropInvalidThinking(t *testing.T) {
	base, reqs := server(t, ok())
	c := anthropic.New(anthropic.Config{BaseURL: base, Model: "m", DropInvalidThinking: true, Headers: map[string]string{"anthropic-beta": "other-beta"}})
	if _, _, err := collect(c, port.ChatRequest{Messages: thinkingHistory()}); err != nil {
		t.Fatal(err)
	}
	r := (*reqs)[0]
	if got := r.header.Get("anthropic-beta"); got != "other-beta,thinking-binding-controls-2026-08-01" {
		t.Errorf("anthropic-beta = %q", got)
	}
	wantJSON(t, r.body["thinking"], `{"type": "adaptive", "block_binding": {"prefix_mismatch_behavior": "drop_block"}}`)
}

// 来自其他厂商的重复或非法调用 ID 在请求内被改为唯一且合法，结果仍指向对应的调用。
func TestToolIDsFromOtherProviders(t *testing.T) {
	base, reqs := server(t, ok())
	turn := func(id string) []conversation.Message {
		return []conversation.Message{
			{Role: conversation.RoleAssistant, ToolCalls: []conversation.ToolCall{{ID: id, Name: "f", Arguments: json.RawMessage(`{}`)}}},
			conversation.NewToolResult(id, "f", "r"),
		}
	}
	msgs := append([]conversation.Message{user("q")}, turn("call_0")...)
	msgs = append(msgs, turn("call_0")...)
	msgs = append(msgs, turn("fn.x:1")...)
	if _, _, err := collect(anthropic.New(anthropic.Config{BaseURL: base, Model: "m"}), port.ChatRequest{Messages: msgs}); err != nil {
		t.Fatal(err)
	}
	seen := map[string]bool{}
	sent := (*reqs)[0].body["messages"].([]any)
	for i := 1; i < len(sent); i += 2 {
		id := sent[i].(map[string]any)["content"].([]any)[0].(map[string]any)["id"].(string)
		ref := sent[i+1].(map[string]any)["content"].([]any)[0].(map[string]any)["tool_use_id"]
		if seen[id] || strings.ContainsAny(id, ".:") || ref != id {
			t.Errorf("id = %q, result refers to %q", id, ref)
		}
		seen[id] = true
	}
	if len(seen) != 3 {
		t.Errorf("ids = %v", seen)
	}
}

func TestStopReasons(t *testing.T) {
	reply := func(stop string, r agenttest.Reply) string {
		s := stream(events(r, "")...)
		s = strings.Replace(s, `"stop_reason":"end_turn"`, `"stop_reason":"`+stop+`"`, 1)
		return strings.Replace(s, `"stop_reason":"tool_use"`, `"stop_reason":"`+stop+`"`, 1)
	}
	text, call := agenttest.TextReply("x"), agenttest.ToolReply(agenttest.Call("t", "f", `{"a":1}`))
	for _, tt := range []struct {
		stop   string
		reply  agenttest.Reply
		finish string
		kind   port.ErrorKind
	}{
		{"max_tokens", text, port.FinishLength, ""},
		{"refusal", text, port.FinishContentFilter, ""},
		{"refusal", call, port.FinishContentFilter, ""},
		{"max_tokens", call, port.FinishLength, port.ErrorBadRequest},
		{"model_context_window_exceeded", call, port.FinishLength, port.ErrorContextLength},
		{"schema_enforcement_failed", text, "schema_enforcement_failed", port.ErrorServer},
	} {
		base, _ := server(t, reply(tt.stop, tt.reply))
		msg, finish, err := collect(anthropic.New(anthropic.Config{BaseURL: base, Model: "m"}), port.ChatRequest{Messages: []conversation.Message{user("q")}})
		if finish != tt.finish || len(msg.ToolCalls) != 0 {
			t.Errorf("%s: finish = %q, calls = %v", tt.stop, finish, msg.ToolCalls)
		}
		if tt.kind == "" && err != nil || tt.kind != "" && !errors.Is(err, tt.kind) {
			t.Errorf("%s: err = %v, want %q", tt.stop, err, tt.kind)
		}
	}
}

// 经过 Agent 后，上层仍能取出统一错误，并区分是否已有输出。
func TestErrorThroughAgent(t *testing.T) {
	overloaded := ev("error", `,"error":{"type":"overloaded_error","message":"Overloaded"}`)
	full := events(agenttest.TextReply("部分"), "")
	for _, partial := range []bool{false, true} {
		body := stream(overloaded)
		if partial {
			body = stream(append(full[:len(full)-2:len(full)-2], overloaded)...)
		}
		base, _ := server(t, body)
		ag, err := agentkit.New("a", agentkit.WithLLM(anthropic.New(anthropic.Config{BaseURL: base, Model: "m"})))
		if err != nil {
			t.Fatal(err)
		}
		_, err = ag.Run(context.Background(), agentkit.RunRequest{Input: "hi"})
		var pe *agentkit.ProviderError
		if !errors.As(err, &pe) || !errors.Is(err, agentkit.ErrorServer) || pe.Partial != partial {
			t.Errorf("partial = %v: err = %#v", partial, err)
		}
	}
}

func TestErrorDetails(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Header.Get("x-case") == "header" {
			w.Header().Set("x-should-retry", "false")
			w.WriteHeader(500)
			_, _ = io.WriteString(w, errorBody("api_error", "x"))
			return
		}
		w.WriteHeader(429)
		_, _ = io.WriteString(w, `{"error":{"type":"rate_limit_error","message":"limit","details":{"error_code":"enforced_spend_limit_reached"}},"request_id":"req_9"}`)
	}))
	defer srv.Close()
	for _, tt := range []struct {
		header string
		kind   port.ErrorKind
	}{{"spend", port.ErrorRateLimited}, {"header", port.ErrorServer}} {
		c := anthropic.New(anthropic.Config{BaseURL: srv.URL, Model: "m", Headers: map[string]string{"x-case": tt.header}})
		_, _, err := collect(c, port.ChatRequest{Messages: []conversation.Message{user("q")}})
		var pe *port.ProviderError
		if !errors.As(err, &pe) || pe.Kind != tt.kind || pe.Retryable {
			t.Errorf("%s: err = %#v", tt.header, pe)
		}
		if tt.header == "spend" && (pe.Code != "enforced_spend_limit_reached" || pe.RequestID != "req_9") {
			t.Errorf("err = %#v", pe)
		}
	}
	_, _, err := collect(anthropic.New(anthropic.Config{BaseURL: srv.URL}), port.ChatRequest{})
	if !errors.Is(err, port.ErrorBadRequest) {
		t.Errorf("missing model: %v", err)
	}
}
