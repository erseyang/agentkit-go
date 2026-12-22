package openai_test

import (
	"encoding/json"
	"errors"
	"fmt"
	"testing"

	"go.qbxhub.com/agentkit-go/adapter/openai"
	"go.qbxhub.com/agentkit-go/agenttest"
	"go.qbxhub.com/agentkit-go/port"
)

func js(v any) string { b, _ := json.Marshal(v); return string(b) }

func events(r agenttest.Reply, _ string) []string {
	var out []string
	add := func(delta string) { out = append(out, `data: {"choices":[{"delta":`+delta+`}]}`) }
	if r.Reasoning != "" {
		add(`{"reasoning_content":` + js(r.Reasoning) + `}`)
	}
	for _, s := range r.Text {
		add(`{"content":` + js(s) + `}`)
	}
	finish := "stop"
	for i, tc := range r.ToolCalls {
		finish = "tool_calls"
		add(fmt.Sprintf(`{"tool_calls":[{"index":%d,"id":%s,"function":{"name":%s,"arguments":""}}]}`, i, js(tc.ID), js(tc.Name)))
		half := len(tc.Arguments) / 2
		for _, a := range []string{string(tc.Arguments[:half]), string(tc.Arguments[half:])} {
			add(fmt.Sprintf(`{"tool_calls":[{"index":%d,"function":{"arguments":%s}}]}`, i, js(a)))
		}
	}
	u := r.Usage
	return append(out,
		`data: {"choices":[{"delta":{},"finish_reason":"`+finish+`"}]}`,
		fmt.Sprintf(`data: {"choices":[],"usage":{"prompt_tokens":%d,"completion_tokens":%d,"prompt_tokens_details":{"cached_tokens":%d},"completion_tokens_details":{"reasoning_tokens":%d}}}`,
			u.PromptTokens, u.CompletionTokens, u.CachedTokens, u.ReasoningTokens),
		`data: [DONE]`)
}

func TestLLMContract(t *testing.T) {
	agenttest.LLMContract{
		Provider: "openai",
		New: func(base string) port.LLM {
			return openai.New(openai.Config{BaseURL: base, APIKey: "k", Model: "m"})
		},
		Events:    events,
		ErrorBody: func(status int) string { return `{"error":{"message":"boom","type":"some_error"}}` },
		ContextLength: func() (int, string) {
			return 400, `{"error":{"message":"too many tokens","code":"context_length_exceeded"}}`
		},
		StreamError: `data: {"error":{"message":"overloaded","type":"server_error"}}`,
		NoSignature: true,
	}.Run(t)
}

// 统一错误之外，原有的 errors.Is / errors.As 判断继续有效。
func TestLegacyErrorsStillMatch(t *testing.T) {
	e := &openai.APIError{StatusCode: 429, Code: "insufficient_quota"}
	err := error(&port.ProviderError{Provider: "openai", Kind: port.ErrorRateLimited, Err: e})
	var got *openai.APIError
	if !errors.Is(err, openai.ErrRateLimited) || !errors.Is(err, port.ErrorRateLimited) || !errors.As(err, &got) {
		t.Fatalf("err = %v", err)
	}
}
