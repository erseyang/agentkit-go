package agenttest

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"

	"go.qbxhub.com/agentkit-go/core/capability"
	"go.qbxhub.com/agentkit-go/core/conversation"
	"go.qbxhub.com/agentkit-go/port"
)

// LLMContract 是所有 port.LLM 适配器都应通过的契约测试集。它自带模拟服务端，
// 适配器的测试只需说明如何创建客户端，以及如何把回复与错误编码成厂商的线上格式。
//
// 校验内容：
//
//   - 流式文本与思考内容逐个推送，用量与结束原因正确；
//   - 系统提示与图片输入进入请求；
//   - 并行工具调用的 ID、名称、参数完整，结果可回传；
//   - 签名类字段经 ProviderMeta 往返，键名带厂商前缀；其他厂商的 ProviderMeta 被忽略；
//   - HTTP 错误、网络错误、超时统一为 *port.ProviderError，类别、可重试与 Retry-After 正确；
//   - 流在任意位置断开时报错，且 Partial 与实际是否产生过增量一致；
//   - 停止迭代或取消 ctx 后释放连接。
type LLMContract struct {
	// Provider 是期望的 ProviderError.Provider，也是 ProviderMeta 键名的前缀。
	Provider string
	// New 创建连接到 baseURL 的客户端，须设置任意非空的模型名。
	New func(baseURL string) port.LLM
	// Events 把一次回复编码为响应流中的各个事件（完整的 SSE 事件，不含末尾空行）。
	// signature 非空时，编码为厂商要求回传的签名字段。
	Events func(r Reply, signature string) []string
	// ErrorBody 返回该状态码对应的厂商错误响应体。
	ErrorBody func(status int) string
	// ContextLength 返回“上下文过长”错误的状态码与响应体。
	ContextLength func() (status int, body string)
	// StreamError 是响应流中途的错误事件（服务端过载）。
	StreamError string
	// NoSignature 表示厂商没有需要回传的签名字段，跳过相应用例。
	NoSignature bool
}

// Run 执行契约测试。
func (c LLMContract) Run(t *testing.T) {
	t.Run("TextReasoningUsage", c.testText)
	t.Run("SystemAndImage", c.testInput)
	t.Run("ParallelToolsRoundTrip", c.testTools)
	t.Run("SignatureRoundTrip", c.testSignature)
	t.Run("ForeignProviderMeta", c.testForeignMeta)
	t.Run("HTTPErrors", c.testHTTPErrors)
	t.Run("NetworkError", c.testNetwork)
	t.Run("Timeout", c.testTimeout)
	t.Run("StreamError", c.testStreamError)
	t.Run("Truncation", c.testTruncation)
	t.Run("CancelReleasesConnection", func(t *testing.T) { c.testRelease(t, true) })
	t.Run("BreakReleasesConnection", func(t *testing.T) { c.testRelease(t, false) })
}

const contractSignature = "U2lnbmF0dXJlLWZvci1jb250cmFjdC10ZXN0"

// serve 启动模拟服务端，按顺序返回各组事件，并记录请求体。
func (c LLMContract) serve(t *testing.T, turns ...[]string) (port.LLM, func(i int) string) {
	t.Helper()
	var mu sync.Mutex
	var bodies []string
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		b, _ := io.ReadAll(r.Body)
		mu.Lock()
		n := len(bodies)
		bodies = append(bodies, string(b))
		mu.Unlock()
		if n >= len(turns) {
			http.Error(w, "unexpected request", http.StatusTeapot)
			return
		}
		writeEvents(w, turns[n])
	}))
	t.Cleanup(srv.Close)
	return c.New(srv.URL), func(i int) string {
		mu.Lock()
		defer mu.Unlock()
		if i >= len(bodies) {
			t.Fatalf("contract: only %d requests were sent", len(bodies))
		}
		return bodies[i]
	}
}

func writeEvents(w http.ResponseWriter, events []string) {
	w.Header().Set("Content-Type", "text/event-stream")
	w.WriteHeader(http.StatusOK)
	w.(http.Flusher).Flush()
	for _, e := range events {
		_, _ = io.WriteString(w, e+"\n\n")
		w.(http.Flusher).Flush()
	}
}

// llmResult 是读完一次流式响应的结果。message 的累积方式与 runner 一致。
type llmResult struct {
	message   conversation.Message
	text      string
	reasoning string
	deltas    int // 产生过内容的 chunk 数
	usage     conversation.Usage
	finish    string
	err       error
}

func drain(ctx context.Context, llm port.LLM, req port.ChatRequest) llmResult {
	r := llmResult{message: conversation.Message{Role: conversation.RoleAssistant}}
	for ch, err := range llm.Stream(ctx, req) {
		if err != nil {
			r.err = err
			break
		}
		if ch.TextDelta != "" || ch.ReasoningDelta != "" || len(ch.ToolCalls) > 0 {
			r.deltas++
		}
		r.text += ch.TextDelta
		r.reasoning += ch.ReasoningDelta
		r.message.ToolCalls = append(r.message.ToolCalls, ch.ToolCalls...)
		for k, v := range ch.ProviderMeta {
			if r.message.ProviderMeta == nil {
				r.message.ProviderMeta = map[string]json.RawMessage{}
			}
			r.message.ProviderMeta[k] = v
		}
		if ch.Usage != nil {
			r.usage = *ch.Usage
		}
		if ch.FinishReason != "" {
			r.finish = ch.FinishReason
		}
	}
	if r.text != "" {
		r.message.Parts = []conversation.ContentPart{conversation.TextPart(r.text)}
	}
	return r
}

func ask(msgs ...conversation.Message) port.ChatRequest {
	if len(msgs) == 0 {
		msgs = []conversation.Message{conversation.NewText(conversation.RoleUser, "hi")}
	}
	return port.ChatRequest{Messages: msgs}
}

func contractReply() Reply {
	return Reply{Reasoning: "先想一下", Text: []string{"你", "好，", "世界"},
		Usage: conversation.Usage{PromptTokens: 100, CompletionTokens: 20, CachedTokens: 40, ReasoningTokens: 5}}
}

func (c LLMContract) testText(t *testing.T) {
	want := contractReply()
	llm, _ := c.serve(t, c.Events(want, ""))
	r := drain(context.Background(), llm, ask())
	if r.err != nil {
		t.Fatal(r.err)
	}
	if r.text != strings.Join(want.Text, "") || r.reasoning != want.Reasoning {
		t.Errorf("text = %q, reasoning = %q", r.text, r.reasoning)
	}
	if r.deltas < len(want.Text)+1 {
		t.Errorf("got %d deltas, want each fragment to be streamed separately", r.deltas)
	}
	if r.usage != want.Usage {
		t.Errorf("usage = %+v, want %+v", r.usage, want.Usage)
	}
	if r.finish != port.FinishStop {
		t.Errorf("finish = %q", r.finish)
	}
}

func (c LLMContract) testInput(t *testing.T) {
	llm, body := c.serve(t, c.Events(TextReply("ok"), ""))
	img := []byte("\x89PNG\r\n\x1a\nimage-bytes")
	r := drain(context.Background(), llm, ask(
		conversation.NewText(conversation.RoleSystem, "SYSTEM-PROMPT"),
		conversation.Message{Role: conversation.RoleUser, Parts: []conversation.ContentPart{
			conversation.TextPart("QUESTION"),
			{Type: conversation.PartImage, Data: img, MIMEType: "image/png"},
		}}))
	if r.err != nil {
		t.Fatal(r.err)
	}
	for _, s := range []string{"SYSTEM-PROMPT", "QUESTION", base64.StdEncoding.EncodeToString(img), "image/png"} {
		if !strings.Contains(body(0), s) {
			t.Errorf("request does not contain %q: %s", s, body(0))
		}
	}
}

func contractCalls() Reply {
	return Reply{Text: []string{"查一下"}, ToolCalls: []conversation.ToolCall{
		Call("call_a", "get_weather", map[string]any{"city": "上海"}),
		Call("call_b", "get_weather", map[string]any{"city": "东京"}),
		Call("call_c", "get_time", map[string]any{}),
	}}
}

func contractTools() []capability.ToolSpec {
	return []capability.ToolSpec{
		{Name: "get_weather", Description: "查天气", Parameters: json.RawMessage(`{"type":"object","properties":{"city":{"type":"string"}},"required":["city"]}`)},
		{Name: "get_time", Description: "查时间"},
	}
}

func (c LLMContract) testTools(t *testing.T) {
	want := contractCalls()
	llm, body := c.serve(t, c.Events(want, ""), c.Events(TextReply("done"), ""))
	req := ask()
	req.Tools = contractTools()
	r := drain(context.Background(), llm, req)
	if r.err != nil {
		t.Fatal(r.err)
	}
	if r.finish != port.FinishToolCalls {
		t.Errorf("finish = %q", r.finish)
	}
	if len(r.message.ToolCalls) != len(want.ToolCalls) {
		t.Fatalf("tool calls = %+v", r.message.ToolCalls)
	}
	for i, tc := range r.message.ToolCalls {
		w := want.ToolCalls[i]
		if tc.ID != w.ID || tc.Name != w.Name || string(tc.Arguments) != string(w.Arguments) {
			t.Errorf("call %d = %s %s %s", i, tc.ID, tc.Name, tc.Arguments)
		}
	}

	req.Messages = append(req.Messages, r.message)
	for _, tc := range r.message.ToolCalls {
		req.Messages = append(req.Messages, conversation.NewToolResult(tc.ID, tc.Name, "RESULT-"+tc.ID))
	}
	if r := drain(context.Background(), llm, req); r.err != nil || r.text != "done" {
		t.Fatalf("second turn: text = %q, err = %v", r.text, r.err)
	}
	second := body(1)
	last := -1
	for _, tc := range want.ToolCalls {
		i := strings.Index(second, "RESULT-"+tc.ID)
		if i <= last {
			t.Errorf("result of %s is missing or out of order: %s", tc.ID, second)
		}
		last = i
		if n := strings.Count(second, `"`+tc.ID+`"`); n != 2 {
			t.Errorf("call ID %s appears %d times, want once in the call and once in the result: %s", tc.ID, n, second)
		}
	}
}

func (c LLMContract) testSignature(t *testing.T) {
	if c.NoSignature {
		t.Skip("provider has no signature field")
	}
	llm, body := c.serve(t, c.Events(contractCalls(), contractSignature), c.Events(TextReply("done"), ""))
	req := ask()
	req.Tools = contractTools()
	r := drain(context.Background(), llm, req)
	if r.err != nil {
		t.Fatal(r.err)
	}
	if len(r.message.ProviderMeta) == 0 {
		t.Fatal("signature was not stored in ProviderMeta")
	}
	for k := range r.message.ProviderMeta {
		if !strings.HasPrefix(k, c.Provider+".") {
			t.Errorf("ProviderMeta key %q lacks the prefix %q", k, c.Provider+".")
		}
	}
	// 会话会被持久化，签名须能经受 JSON 往返。
	raw, _ := json.Marshal(r.message)
	var restored conversation.Message
	if err := json.Unmarshal(raw, &restored); err != nil {
		t.Fatal(err)
	}
	req.Messages = append(req.Messages, restored)
	for _, tc := range r.message.ToolCalls {
		req.Messages = append(req.Messages, conversation.NewToolResult(tc.ID, tc.Name, "ok"))
	}
	if r := drain(context.Background(), llm, req); r.err != nil {
		t.Fatal(r.err)
	}
	if n := strings.Count(body(1), contractSignature); n != 1 {
		t.Errorf("signature was sent back %d times, want 1: %s", n, body(1))
	}
}

func (c LLMContract) testForeignMeta(t *testing.T) {
	llm, body := c.serve(t, c.Events(TextReply("ok"), ""))
	meta := map[string]json.RawMessage{}
	for _, k := range []string{"openai.x", "anthropic.thinking", "gemini.parts", "reasoning_content", "unknown.sig"} {
		if !strings.HasPrefix(k, c.Provider+".") {
			meta[k] = json.RawMessage(`[{"type":"thinking","kind":"text","signature":"FOREIGN"}]`)
		}
	}
	// 其他厂商的调用 ID 可能含本厂商不接受的字符，参数也可能不是合法 JSON。
	call := conversation.ToolCall{ID: "functions.get_time:0", Name: "get_time", Arguments: json.RawMessage(`{"broken`)}
	req := ask(
		conversation.NewText(conversation.RoleUser, "hi"),
		conversation.Message{Role: conversation.RoleAssistant, ToolCalls: []conversation.ToolCall{call}, ProviderMeta: meta},
		conversation.NewToolResult(call.ID, call.Name, "TIME"),
		conversation.NewText(conversation.RoleUser, "NEXT"),
	)
	req.Tools = contractTools()
	if r := drain(context.Background(), llm, req); r.err != nil {
		t.Fatalf("switching providers must not fail: %v", r.err)
	}
	if strings.Contains(body(0), "FOREIGN") {
		t.Errorf("foreign ProviderMeta was sent: %s", body(0))
	}
	if !strings.Contains(body(0), "TIME") || !strings.Contains(body(0), "NEXT") {
		t.Errorf("history is incomplete: %s", body(0))
	}
}

// checkError 校验统一错误的公共字段并返回它。
func (c LLMContract) checkError(t *testing.T, r llmResult, kind port.ErrorKind) *port.ProviderError {
	t.Helper()
	var pe *port.ProviderError
	if !errors.As(r.err, &pe) {
		t.Fatalf("err = %T %v, want *port.ProviderError", r.err, r.err)
	}
	if pe.Provider != c.Provider {
		t.Errorf("provider = %q", pe.Provider)
	}
	if pe.Kind != kind || !errors.Is(r.err, kind) {
		t.Errorf("kind = %q, want %q (%v)", pe.Kind, kind, r.err)
	}
	if pe.Partial != (r.deltas > 0) {
		t.Errorf("Partial = %v after %d deltas", pe.Partial, r.deltas)
	}
	return pe
}

func (c LLMContract) testHTTPErrors(t *testing.T) {
	type tc struct {
		name      string
		status    int
		body      string
		kind      port.ErrorKind
		retryable bool
	}
	cases := []tc{
		{"unauthorized", 401, "", port.ErrorAuth, false},
		{"forbidden", 403, "", port.ErrorAuth, false},
		{"not found", 404, "", port.ErrorNotFound, false},
		{"bad request", 400, "", port.ErrorBadRequest, false},
		{"rate limited", 429, "", port.ErrorRateLimited, true},
		{"server", 500, "", port.ErrorServer, true},
		{"unavailable", 503, "", port.ErrorServer, true},
		{"gateway timeout", 504, "", port.ErrorTimeout, true},
		{"non-JSON body", 502, "<html>bad gateway</html>", port.ErrorServer, true},
	}
	for i := range cases {
		if cases[i].body == "" {
			cases[i].body = c.ErrorBody(cases[i].status)
		}
	}
	status, body := c.ContextLength()
	cases = append(cases, tc{"context length", status, body, port.ErrorContextLength, false})

	for _, tt := range cases {
		t.Run(tt.name, func(t *testing.T) {
			srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
				w.Header().Set("Retry-After", "7")
				w.WriteHeader(tt.status)
				_, _ = io.WriteString(w, tt.body)
			}))
			defer srv.Close()
			pe := c.checkError(t, drain(context.Background(), c.New(srv.URL), ask()), tt.kind)
			if pe.StatusCode != tt.status || pe.Retryable != tt.retryable || pe.RetryAfter != 7*time.Second {
				t.Errorf("status = %d, retryable = %v, retry after = %s", pe.StatusCode, pe.Retryable, pe.RetryAfter)
			}
			if pe.Message == "" {
				t.Error("message is empty")
			}
		})
	}
}

func (c LLMContract) testNetwork(t *testing.T) {
	srv := httptest.NewServer(http.NotFoundHandler())
	srv.Close()
	pe := c.checkError(t, drain(context.Background(), c.New(srv.URL), ask()), port.ErrorNetwork)
	if pe.StatusCode != 0 || !pe.Retryable {
		t.Errorf("status = %d, retryable = %v", pe.StatusCode, pe.Retryable)
	}
}

func (c LLMContract) testTimeout(t *testing.T) {
	release := make(chan struct{})
	srv := httptest.NewServer(http.HandlerFunc(func(_ http.ResponseWriter, r *http.Request) {
		_, _ = io.Copy(io.Discard, r.Body)
		select {
		case <-r.Context().Done():
		case <-release:
		}
	}))
	defer srv.Close()
	defer close(release)
	ctx, cancel := context.WithTimeout(context.Background(), 50*time.Millisecond)
	defer cancel()
	r := drain(ctx, c.New(srv.URL), ask())
	pe := c.checkError(t, r, port.ErrorTimeout)
	if !errors.Is(r.err, context.DeadlineExceeded) || pe.Retryable {
		t.Errorf("err = %v, retryable = %v", r.err, pe.Retryable)
	}
}

func (c LLMContract) testStreamError(t *testing.T) {
	events := c.Events(TextReply("部分", "内容"), "")
	for _, n := range []int{0, len(events) - 1} { // 首个增量之前、之后
		llm, _ := c.serve(t, append(events[:n:n], c.StreamError))
		pe := c.checkError(t, drain(context.Background(), llm, ask()), port.ErrorServer)
		if pe.StatusCode != http.StatusOK || !pe.Retryable {
			t.Errorf("status = %d, retryable = %v", pe.StatusCode, pe.Retryable)
		}
	}
}

// testTruncation 在每个事件之后断开一次。
func (c LLMContract) testTruncation(t *testing.T) {
	want := contractReply()
	events := c.Events(want, "")
	var before, after int
	for n := range len(events) {
		llm, _ := c.serve(t, events[:n])
		r := drain(context.Background(), llm, ask())
		if r.err == nil {
			// 结束标志之后的事件（如用量）缺失可以容忍，但内容必须完整。
			if r.text != strings.Join(want.Text, "") {
				t.Errorf("cut after event %d: truncated text %q was reported as success", n, r.text)
			}
			continue
		}
		pe := c.checkError(t, r, port.ErrorNetwork)
		if !errors.Is(r.err, io.ErrUnexpectedEOF) || !pe.Retryable {
			t.Errorf("cut after event %d: err = %v, retryable = %v", n, r.err, pe.Retryable)
		}
		if pe.Partial {
			after++
		} else {
			before++
		}
	}
	if before == 0 || after == 0 {
		t.Errorf("covered %d cuts before and %d after the first delta, want both", before, after)
	}
}

// testRelease 收到首个增量后取消 ctx 或停止迭代，服务端应观察到连接关闭。
func (c LLMContract) testRelease(t *testing.T, cancelCtx bool) {
	events := c.Events(TextReply("第一段", "第二段"), "")
	closed := make(chan struct{})
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_, _ = io.Copy(io.Discard, r.Body)
		writeEvents(w, events[:len(events)-1]) // 不结束响应
		select {
		case <-r.Context().Done():
			close(closed)
		case <-time.After(5 * time.Second):
		}
	}))
	defer srv.Close()

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	var res llmResult
	for ch, err := range c.New(srv.URL).Stream(ctx, ask()) {
		if err != nil {
			res.err = err
			break
		}
		if ch.TextDelta == "" {
			continue
		}
		res.deltas++
		if !cancelCtx {
			break
		}
		cancel()
	}
	if cancelCtx {
		pe := c.checkError(t, res, port.ErrorCanceled)
		if !errors.Is(res.err, context.Canceled) || pe.Retryable {
			t.Errorf("err = %v, retryable = %v", res.err, pe.Retryable)
		}
	}
	select {
	case <-closed:
	case <-time.After(3 * time.Second):
		t.Fatal("connection was not released")
	}
}

// LLMLiveContract 用真实服务校验适配器，供 integration 标签下的测试使用。
// 覆盖文本与用量、工具调用与结果回传（含厂商签名）、原生 JSON Schema（能力声明支持时）。
type LLMLiveContract struct {
	LLM port.LLM
	// Timeout 是单个用例的上限，默认 2 分钟。
	Timeout time.Duration
}

// Run 执行真实服务测试。
func (c LLMLiveContract) Run(t *testing.T) {
	if c.Timeout <= 0 {
		c.Timeout = 2 * time.Minute
	}
	run := func(t *testing.T, req port.ChatRequest) llmResult {
		t.Helper()
		ctx, cancel := context.WithTimeout(context.Background(), c.Timeout)
		defer cancel()
		r := drain(ctx, c.LLM, req)
		if r.err != nil {
			t.Fatal(r.err)
		}
		return r
	}
	t.Run("Text", func(t *testing.T) {
		r := run(t, ask(conversation.NewText(conversation.RoleSystem, "Answer with a single word."),
			conversation.NewText(conversation.RoleUser, "What is the capital of France?")))
		if !strings.Contains(strings.ToLower(r.text), "paris") || r.finish != port.FinishStop {
			t.Errorf("text = %q, finish = %q", r.text, r.finish)
		}
		if r.usage.PromptTokens == 0 || r.usage.CompletionTokens == 0 {
			t.Errorf("usage = %+v", r.usage)
		}
	})
	t.Run("Tools", func(t *testing.T) {
		req := ask(conversation.NewText(conversation.RoleUser,
			"Use get_weather for Shanghai and for Tokyo (call it for both cities at once), then name the warmer city."))
		req.Tools = contractTools()[:1]
		answers := map[string]string{"shanghai": "31 degrees", "上海": "31 degrees"}
		called := 0
		for range 4 {
			r := run(t, req)
			if len(r.message.ToolCalls) == 0 {
				if called < 2 || !strings.Contains(strings.ToLower(r.text), "shanghai") {
					t.Errorf("calls = %d, text = %q", called, r.text)
				}
				return
			}
			req.Messages = append(req.Messages, r.message)
			for _, tc := range r.message.ToolCalls {
				called++
				var in struct{ City string }
				if err := json.Unmarshal(tc.Arguments, &in); err != nil {
					t.Fatalf("arguments %s: %v", tc.Arguments, err)
				}
				out := "12 degrees"
				for k, v := range answers {
					if strings.Contains(strings.ToLower(in.City), k) {
						out = v
					}
				}
				req.Messages = append(req.Messages, conversation.NewToolResult(tc.ID, tc.Name, out))
			}
		}
		t.Error("model did not finish within 4 steps")
	})
	t.Run("JSONSchema", func(t *testing.T) {
		if !c.LLM.Capabilities().NativeJSONSchema {
			t.Skip("native JSON schema is not declared")
		}
		req := ask(conversation.NewText(conversation.RoleUser, "Alice is 30 years old. Extract the person."))
		req.ResponseFormat = &port.ResponseFormat{Name: "person", Strict: true, Schema: json.RawMessage(
			`{"type":"object","properties":{"name":{"type":"string"},"age":{"type":"integer"}},"required":["name","age"],"additionalProperties":false}`)}
		var out struct {
			Name string
			Age  int
		}
		if r := run(t, req); json.Unmarshal([]byte(r.text), &out) != nil || out.Name != "Alice" || out.Age != 30 {
			t.Errorf("text = %q", r.text)
		}
	})
}
