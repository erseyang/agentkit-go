package gemini_test

import (
	"encoding/json"
	"fmt"
	"testing"

	"go.qbxhub.com/agentkit-go/adapter/gemini"
	"go.qbxhub.com/agentkit-go/agenttest"
	"go.qbxhub.com/agentkit-go/port"
)

func js(v any) string { b, _ := json.Marshal(v); return string(b) }

func partEvent(part string) string {
	return `data: {"candidates":[{"content":{"role":"model","parts":[` + part + `]}}]}`
}

// events 把签名放在第一个函数调用上，与官方文档描述一致。
func events(r agenttest.Reply, signature string) []string {
	var out []string
	if r.Reasoning != "" {
		out = append(out, partEvent(`{"text":`+js(r.Reasoning)+`,"thought":true}`))
	}
	for _, s := range r.Text {
		out = append(out, partEvent(`{"text":`+js(s)+`}`))
	}
	for i, tc := range r.ToolCalls {
		sig := ""
		if i == 0 && signature != "" {
			sig = `,"thoughtSignature":` + js(signature)
		}
		out = append(out, partEvent(`{"functionCall":{"id":`+js(tc.ID)+`,"name":`+js(tc.Name)+`,"args":`+string(tc.Arguments)+`}`+sig+`}`))
	}
	u := r.Usage
	return append(out, fmt.Sprintf(`data: {"candidates":[{"content":{"role":"model","parts":[{"text":""}]},"finishReason":"STOP"}],"usageMetadata":{"promptTokenCount":%d,"cachedContentTokenCount":%d,"candidatesTokenCount":%d,"thoughtsTokenCount":%d}}`,
		u.PromptTokens, u.CachedTokens, u.CompletionTokens-u.ReasoningTokens, u.ReasoningTokens))
}

func errorBody(code int, status, msg string) string {
	return fmt.Sprintf(`{"error":{"code":%d,"message":%s,"status":%s}}`, code, js(msg), js(status))
}

func TestLLMContract(t *testing.T) {
	agenttest.LLMContract{
		Provider: "gemini",
		New: func(base string) port.LLM {
			return gemini.New(gemini.Config{BaseURL: base, APIKey: "k", Model: "gemini-4-hydrogen"})
		},
		Events:    events,
		ErrorBody: func(status int) string { return errorBody(status, "SOME_STATUS", "boom") },
		ContextLength: func() (int, string) {
			return 500, errorBody(500, "INTERNAL", "Your input context is too long.")
		},
		StreamError: "data: " + errorBody(503, "UNAVAILABLE", "overloaded"),
	}.Run(t)
}
