package anthropic_test

import (
	"encoding/json"
	"fmt"
	"testing"

	"go.qbxhub.com/agentkit-go/adapter/anthropic"
	"go.qbxhub.com/agentkit-go/agenttest"
	"go.qbxhub.com/agentkit-go/port"
)

func js(v any) string { b, _ := json.Marshal(v); return string(b) }

func ev(typ, rest string) string {
	return "event: " + typ + "\ndata: " + `{"type":"` + typ + `"` + rest + `}`
}

// events 按官方文档的事件顺序编码一次回复。
func events(r agenttest.Reply, signature string) []string {
	u := r.Usage
	const written = 10 // 缓存写入量，也应计入输入总量
	fresh := max(u.PromptTokens-u.CachedTokens-written, 0)
	write := u.PromptTokens - u.CachedTokens - fresh
	out := []string{ev("message_start", fmt.Sprintf(
		`,"message":{"id":"msg_1","type":"message","role":"assistant","content":[],"usage":{"input_tokens":%d,"cache_read_input_tokens":%d,"cache_creation_input_tokens":%d,"output_tokens":1}}`,
		fresh, u.CachedTokens, write))}
	idx := 0
	block := func(start string, deltas ...string) {
		out = append(out, ev("content_block_start", fmt.Sprintf(`,"index":%d,"content_block":%s`, idx, start)))
		for _, d := range deltas {
			out = append(out, ev("content_block_delta", fmt.Sprintf(`,"index":%d,"delta":%s`, idx, d)))
		}
		out = append(out, ev("content_block_stop", fmt.Sprintf(`,"index":%d`, idx)))
		idx++
	}
	if r.Reasoning != "" || signature != "" {
		block(`{"type":"thinking","thinking":"","signature":""}`,
			`{"type":"thinking_delta","thinking":`+js(r.Reasoning)+`}`,
			`{"type":"signature_delta","signature":`+js(signature)+`}`)
	}
	out = append(out, ev("ping", ""))
	var deltas []string
	for _, s := range r.Text {
		deltas = append(deltas, `{"type":"text_delta","text":`+js(s)+`}`)
	}
	if len(deltas) > 0 {
		block(`{"type":"text","text":""}`, deltas...)
	}
	stop := "end_turn"
	for _, tc := range r.ToolCalls {
		stop = "tool_use"
		half := len(tc.Arguments) / 2
		block(`{"type":"tool_use","id":`+js(tc.ID)+`,"name":`+js(tc.Name)+`,"input":{}}`,
			`{"type":"input_json_delta","partial_json":""}`,
			`{"type":"input_json_delta","partial_json":`+js(string(tc.Arguments[:half]))+`}`,
			`{"type":"input_json_delta","partial_json":`+js(string(tc.Arguments[half:]))+`}`)
	}
	return append(out,
		ev("message_delta", fmt.Sprintf(`,"delta":{"stop_reason":"%s","stop_sequence":null},"usage":{"output_tokens":%d,"output_tokens_details":{"thinking_tokens":%d}}`,
			stop, u.CompletionTokens, u.ReasoningTokens)),
		ev("message_stop", ""))
}

func errorBody(typ, msg string) string {
	return `{"type":"error","error":{"type":` + js(typ) + `,"message":` + js(msg) + `},"request_id":"req_1"}`
}

func TestLLMContract(t *testing.T) {
	types := map[int]string{400: "invalid_request_error", 401: "authentication_error", 403: "permission_error",
		404: "not_found_error", 429: "rate_limit_error", 500: "api_error", 503: "overloaded_error", 504: "timeout_error"}
	agenttest.LLMContract{
		Provider: "anthropic",
		New: func(base string) port.LLM {
			return anthropic.New(anthropic.Config{BaseURL: base, APIKey: "k", Model: "m"})
		},
		Events:    events,
		ErrorBody: func(status int) string { return errorBody(types[status], "boom") },
		ContextLength: func() (int, string) {
			return 400, errorBody("invalid_request_error", "prompt is too long: 1000001 tokens > 1000000 maximum")
		},
		StreamError: ev("error", `,"error":{"type":"overloaded_error","message":"Overloaded"}`),
	}.Run(t)
}
