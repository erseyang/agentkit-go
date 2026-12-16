package openai

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"go.qbxhub.com/agentkit-go/domain/capability"
	"go.qbxhub.com/agentkit-go/domain/conversation"
	"go.qbxhub.com/agentkit-go/port"
)

// sseServer 返回按行输出 SSE 的测试服务器，并记录最后一次请求体。
func sseServer(t *testing.T, lines []string, gotBody *wireRequest, gotAuth *string) *httptest.Server {
	t.Helper()
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/v1/chat/completions" {
			http.NotFound(w, r)
			return
		}
		if gotAuth != nil {
			*gotAuth = r.Header.Get("Authorization")
		}
		if gotBody != nil {
			b, _ := io.ReadAll(r.Body)
			if err := json.Unmarshal(b, gotBody); err != nil {
				t.Errorf("decode request: %v", err)
			}
		}
		w.Header().Set("Content-Type", "text/event-stream")
		for _, l := range lines {
			fmt.Fprintf(w, "%s\n\n", l)
			w.(http.Flusher).Flush()
		}
	}))
	t.Cleanup(srv.Close)
	return srv
}

func collect(t *testing.T, c *Client, req port.ChatRequest) ([]port.ChatChunk, error) {
	t.Helper()
	var out []port.ChatChunk
	for ch, err := range c.Stream(context.Background(), req) {
		if err != nil {
			return out, err
		}
		out = append(out, ch)
	}
	return out, nil
}

func userReq(text string) port.ChatRequest {
	return port.ChatRequest{Messages: []conversation.Message{conversation.NewText(conversation.RoleUser, text)}}
}

func TestStreamTextReasoningUsage(t *testing.T) {
	var body wireRequest
	var auth string
	srv := sseServer(t, []string{
		`: keep-alive`,
		`data: {"choices":[{"delta":{"reasoning_content":"先想"}}]}`,
		`data: {"choices":[{"delta":{"reasoning":"一下"}}]}`,
		`data: {"choices":[{"delta":{"content":"你"}}]}`,
		`data: {"choices":[{"delta":{"content":"好"},"finish_reason":"stop"}]}`,
		`data: {"choices":[],"usage":{"prompt_tokens":10,"completion_tokens":5,"prompt_tokens_details":{"cached_tokens":4}}}`,
		`data: [DONE]`,
	}, &body, &auth)

	c := New(Config{BaseURL: srv.URL + "/v1/", APIKey: "sk-test", Model: "m1"})
	chunks, err := collect(t, c, userReq("hi"))
	if err != nil {
		t.Fatal(err)
	}
	var text, reasoning strings.Builder
	for _, ch := range chunks {
		text.WriteString(ch.TextDelta)
		reasoning.WriteString(ch.ReasoningDelta)
	}
	if text.String() != "你好" || reasoning.String() != "先想一下" {
		t.Errorf("text=%q reasoning=%q", text.String(), reasoning.String())
	}
	last := chunks[len(chunks)-1]
	if last.FinishReason != "stop" || last.Usage == nil || last.Usage.PromptTokens != 10 || last.Usage.CachedTokens != 4 {
		t.Errorf("final chunk = %+v usage=%+v", last, last.Usage)
	}
	if string(last.ProviderMeta[MetaReasoningContent]) != `"先想一下"` {
		t.Errorf("provider meta = %s", last.ProviderMeta[MetaReasoningContent])
	}
	if auth != "Bearer sk-test" {
		t.Errorf("auth = %q", auth)
	}
	if body.Model != "m1" || !body.Stream || body.StreamOptions == nil || !body.StreamOptions.IncludeUsage {
		t.Errorf("request = %+v", body)
	}
	if body.Messages[0].Content != "hi" {
		t.Errorf("content = %#v", body.Messages[0].Content)
	}
}

func TestStreamFragmentedParallelToolCalls(t *testing.T) {
	srv := sseServer(t, []string{
		`data: {"choices":[{"delta":{"tool_calls":[{"index":0,"id":"call_a","type":"function","function":{"name":"get_weather","arguments":""}}]}}]}`,
		`data: {"choices":[{"delta":{"tool_calls":[{"index":1,"id":"call_b","type":"function","function":{"name":"get_","arguments":"{\"ci"}}]}}]}`,
		`data: {"choices":[{"delta":{"tool_calls":[{"index":0,"function":{"arguments":"{\"city\":"}}]}}]}`,
		`data: {"choices":[{"delta":{"tool_calls":[{"index":1,"function":{"name":"weather","arguments":"ty\":\"东京\"}"}}]}}]}`,
		`data: {"choices":[{"delta":{"tool_calls":[{"index":0,"function":{"arguments":"\"上海\"}"}}]},"finish_reason":"tool_calls"}]}`,
		`data: [DONE]`,
	}, nil, nil)

	c := New(Config{BaseURL: srv.URL + "/v1", Model: "m"})
	chunks, err := collect(t, c, userReq("x"))
	if err != nil {
		t.Fatal(err)
	}
	calls := chunks[len(chunks)-1].ToolCalls
	if len(calls) != 2 {
		t.Fatalf("calls = %+v", calls)
	}
	want := []struct{ id, name, args string }{
		{"call_a", "get_weather", `{"city":"上海"}`},
		{"call_b", "get_weather", `{"city":"东京"}`},
	}
	for i, w := range want {
		if calls[i].ID != w.id || calls[i].Name != w.name || string(calls[i].Arguments) != w.args {
			t.Errorf("[%d] = %s %s %s", i, calls[i].ID, calls[i].Name, calls[i].Arguments)
		}
	}
}

// Ollama 风格：每个调用一次性完整给出，可能没有 index 或 index 都为 0。
func TestStreamOllamaStyleToolCalls(t *testing.T) {
	srv := sseServer(t, []string{
		`data: {"choices":[{"delta":{"tool_calls":[{"id":"call_1","index":0,"type":"function","function":{"name":"add","arguments":"{\"a\":1,\"b\":2}"}}]}}]}`,
		`data: {"choices":[{"delta":{"tool_calls":[{"id":"call_2","index":0,"type":"function","function":{"name":"add","arguments":"{\"a\":3,\"b\":4}"}}]}}]}`,
		`data: {"choices":[{"delta":{"tool_calls":[{"id":"call_3","type":"function","function":{"name":"noargs","arguments":""}}]}}]}`,
		`data: {"choices":[{"delta":{},"finish_reason":"tool_calls"}]}`,
		`data: [DONE]`,
	}, nil, nil)

	c := New(Config{BaseURL: srv.URL + "/v1", Model: "m"})
	chunks, err := collect(t, c, userReq("x"))
	if err != nil {
		t.Fatal(err)
	}
	calls := chunks[len(chunks)-1].ToolCalls
	if len(calls) != 3 || string(calls[1].Arguments) != `{"a":3,"b":4}` || string(calls[2].Arguments) != "{}" {
		t.Fatalf("calls = %+v", calls)
	}
}

func TestHTTPErrorMapping(t *testing.T) {
	tests := []struct {
		status int
		body   string
		is     error
		msg    string
	}{
		{429, `{"error":{"message":"slow down","type":"rate_limit","code":"rate_limit_exceeded"}}`, ErrRateLimited, "slow down"},
		{401, `{"error":{"message":"bad key","code":401}}`, ErrAuth, "bad key"},
		{404, `{"error":"model \"qwen\" not found, try pulling it first"}`, ErrNotFound, "not found"},
		{400, `{"error":{"message":"This model's maximum context length is 8192","code":"context_length_exceeded"}}`, ErrContextLength, "maximum context"},
		{502, `upstream down`, ErrServer, "upstream down"},
	}
	for _, tt := range tests {
		t.Run(fmt.Sprint(tt.status), func(t *testing.T) {
			srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				w.WriteHeader(tt.status)
				io.WriteString(w, tt.body)
			}))
			defer srv.Close()
			_, err := collect(t, New(Config{BaseURL: srv.URL, Model: "m"}), userReq("x"))
			if !errors.Is(err, tt.is) {
				t.Fatalf("err = %v, want Is %v", err, tt.is)
			}
			var apiErr *APIError
			if !errors.As(err, &apiErr) || !strings.Contains(apiErr.Message, tt.msg) {
				t.Errorf("err = %#v", err)
			}
		})
	}
}

func TestInStreamErrorAndTruncation(t *testing.T) {
	srv := sseServer(t, []string{
		`data: {"choices":[{"delta":{"content":"部分"}}]}`,
		`data: {"error":{"message":"overloaded","type":"server_error"}}`,
	}, nil, nil)
	_, err := collect(t, New(Config{BaseURL: srv.URL + "/v1", Model: "m"}), userReq("x"))
	var apiErr *APIError
	if !errors.As(err, &apiErr) || apiErr.Message != "overloaded" {
		t.Errorf("err = %v", err)
	}

	srv2 := sseServer(t, []string{`data: {"choices":[{"delta":{"content":"半"}}]}`}, nil, nil)
	_, err = collect(t, New(Config{BaseURL: srv2.URL + "/v1", Model: "m"}), userReq("x"))
	if !errors.Is(err, io.ErrUnexpectedEOF) {
		t.Errorf("truncated stream err = %v", err)
	}
}

func TestBreakClosesConnection(t *testing.T) {
	closed := make(chan struct{})
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "text/event-stream")
		for i := 0; ; i++ {
			if _, err := fmt.Fprintf(w, "data: {\"choices\":[{\"delta\":{\"content\":\"t%d\"}}]}\n\n", i); err != nil {
				break
			}
			w.(http.Flusher).Flush()
			select {
			case <-r.Context().Done():
				close(closed)
				return
			case <-time.After(5 * time.Millisecond):
			}
		}
		close(closed)
	}))
	defer srv.Close()

	c := New(Config{BaseURL: srv.URL, Model: "m"})
	n := 0
	for _, err := range c.Stream(context.Background(), userReq("x")) {
		if err != nil {
			t.Fatal(err)
		}
		if n++; n == 3 {
			break
		}
	}
	select {
	case <-closed:
	case <-time.After(2 * time.Second):
		t.Fatal("server did not observe client disconnect after break")
	}
}

func TestRequestConversion(t *testing.T) {
	var body wireRequest
	srv := sseServer(t, []string{`data: {"choices":[{"delta":{"content":"ok"},"finish_reason":"stop"}]}`, `data: [DONE]`}, &body, nil)
	c := New(Config{BaseURL: srv.URL + "/v1", Model: "default", SendReasoningBack: true})

	temp := 0.2
	req := port.ChatRequest{
		Model: "override",
		Messages: []conversation.Message{
			conversation.NewText(conversation.RoleSystem, "sys"),
			{Role: conversation.RoleUser, Parts: []conversation.ContentPart{
				conversation.TextPart("看图"),
				{Type: conversation.PartImage, Data: []byte{1, 2, 3}, MIMEType: "image/jpeg"},
			}},
			{Role: conversation.RoleAssistant,
				ToolCalls:    []conversation.ToolCall{{ID: "c1", Name: "add", Arguments: json.RawMessage(`{"a":1}`)}},
				ProviderMeta: map[string]json.RawMessage{MetaReasoningContent: json.RawMessage(`"想过了"`)}},
			conversation.NewToolResult("c1", "add", `{"sum":1}`),
		},
		Tools:          []capability.ToolSpec{{Name: "add", Description: "加法", Parameters: json.RawMessage(`{"type":"object"}`)}},
		ResponseFormat: &port.ResponseFormat{Name: "out", Schema: json.RawMessage(`{"type":"object"}`), Strict: true},
		Temperature:    &temp,
	}
	if _, err := collect(t, c, req); err != nil {
		t.Fatal(err)
	}
	if body.Model != "override" || *body.Temperature != 0.2 {
		t.Errorf("model=%s temp=%v", body.Model, body.Temperature)
	}
	parts, _ := json.Marshal(body.Messages[1].Content)
	if !strings.Contains(string(parts), `"data:image/jpeg;base64,AQID"`) {
		t.Errorf("image part = %s", parts)
	}
	asst := body.Messages[2]
	if asst.Content != nil || len(asst.ToolCalls) != 1 || asst.ToolCalls[0].Function.Arguments != `{"a":1}` || asst.ReasoningContent != "想过了" {
		t.Errorf("assistant = %+v", asst)
	}
	tool := body.Messages[3]
	if tool.Role != "tool" || tool.ToolCallID != "c1" || tool.Name != "" || tool.Content != `{"sum":1}` {
		t.Errorf("tool = %+v", tool)
	}
	if len(body.Tools) != 1 || body.Tools[0].Type != "function" || body.Tools[0].Function.Name != "add" {
		t.Errorf("tools = %+v", body.Tools)
	}
	if body.ResponseFormat == nil || body.ResponseFormat.Type != "json_schema" || !body.ResponseFormat.JSONSchema.Strict {
		t.Errorf("response_format = %+v", body.ResponseFormat)
	}
}
