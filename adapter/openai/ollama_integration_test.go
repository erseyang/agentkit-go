//go:build integration

// 本地 Ollama（OpenAI 兼容接口 /v1）集成测试。
//
// 准备：
//
//	ollama serve
//	ollama pull qwen2.5:3b      # 或任意支持工具调用的模型
//
// 运行：
//
//	make ollama-test
//	# 或自定义地址与模型：
//	OLLAMA_BASE_URL=http://localhost:11434/v1 OLLAMA_MODEL=qwen3:4b \
//	  go test -tags integration -run Ollama -v ./adapter/openai/
//
// Ollama 未启动或模型未拉取时测试会自动跳过。
package openai_test

import (
	"context"
	"encoding/json"
	"net/http"
	"os"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	agentkit "go.qbxhub.com/agentkit-go"
	"go.qbxhub.com/agentkit-go/adapter/openai"
	"go.qbxhub.com/agentkit-go/domain/conversation"
	"go.qbxhub.com/agentkit-go/port"
)

func ollamaClient(t *testing.T, caps port.LLMCapabilities) *openai.Client {
	t.Helper()
	base := os.Getenv("OLLAMA_BASE_URL")
	if base == "" {
		base = "http://localhost:11434/v1"
	}
	model := os.Getenv("OLLAMA_MODEL")
	if model == "" {
		model = "qwen2.5:3b"
	}

	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	req, _ := http.NewRequestWithContext(ctx, http.MethodGet, strings.TrimRight(base, "/")+"/models", nil)
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Skipf("Ollama 不可用（%s）：%v —— 先运行 `ollama serve`", base, err)
	}
	defer resp.Body.Close()
	var list struct {
		Data []struct {
			ID string `json:"id"`
		} `json:"data"`
	}
	_ = json.NewDecoder(resp.Body).Decode(&list)
	found := false
	for _, m := range list.Data {
		if m.ID == model || m.ID == model+":latest" {
			found = true
		}
	}
	if !found {
		t.Skipf("Ollama 中没有模型 %s —— 先运行 `ollama pull %s`，或用 OLLAMA_MODEL 指定已有模型", model, model)
	}
	t.Logf("Ollama: %s  model: %s", base, model)
	return openai.New(openai.Config{BaseURL: base, Model: model, Capabilities: caps})
}

func testCtx(t *testing.T) context.Context {
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Minute)
	t.Cleanup(cancel)
	return ctx
}

func TestOllamaStreamText(t *testing.T) {
	c := ollamaClient(t, port.LLMCapabilities{})
	req := port.ChatRequest{Messages: []conversation.Message{
		conversation.NewText(conversation.RoleUser, "用一句话介绍 Go 语言。"),
	}}
	var text strings.Builder
	deltas := 0
	var last port.ChatChunk
	for ch, err := range c.Stream(testCtx(t), req) {
		if err != nil {
			t.Fatal(err)
		}
		if ch.TextDelta != "" {
			deltas++
			text.WriteString(ch.TextDelta)
		}
		last = ch
	}
	t.Logf("%d 个增量：%s", deltas, text.String())
	if text.Len() == 0 {
		t.Fatal("没有收到文本")
	}
	if last.FinishReason == "" {
		t.Errorf("缺少 finish_reason")
	}
	if last.Usage == nil || last.Usage.CompletionTokens == 0 {
		t.Logf("未返回 usage（旧版 Ollama 不支持 stream_options）：%+v", last.Usage)
	}
}

type addArgs struct {
	A int `json:"a" desc:"第一个加数"`
	B int `json:"b" desc:"第二个加数"`
}

func TestOllamaAgentToolCalling(t *testing.T) {
	var calls atomic.Int32
	add := agentkit.NewTool("add", "计算两个整数之和。涉及加法时必须调用本工具。",
		func(ctx context.Context, in addArgs) (map[string]int, error) {
			calls.Add(1)
			return map[string]int{"sum": in.A + in.B}, nil
		})
	ag, err := agentkit.New("ollama-agent",
		agentkit.WithLLM(ollamaClient(t, port.LLMCapabilities{})),
		agentkit.WithSystemPrompt("你是计算助手。做加法时必须调用 add 工具，不要心算。"),
		agentkit.WithTools(add),
		agentkit.WithBudget(agentkit.Budget{MaxSteps: 5}),
	)
	if err != nil {
		t.Fatal(err)
	}
	var answer strings.Builder
	for ev, err := range ag.RunStream(testCtx(t), agentkit.RunRequest{Input: "请用 add 工具计算 1234 加 4321，并告诉我结果。"}) {
		if err != nil {
			t.Fatal(err)
		}
		switch ev.Type {
		case agentkit.EventToolCall:
			t.Logf("工具调用：%s %s", ev.ToolCall.Name, ev.ToolCall.Arguments)
		case agentkit.EventToolResult:
			t.Logf("工具结果：%s", ev.ToolResult.Content)
		case agentkit.EventRunCompleted:
			answer.WriteString(ev.Message.Text())
		}
	}
	t.Logf("回答：%s", answer.String())
	if calls.Load() == 0 {
		t.Fatal("模型没有调用 add 工具")
	}
	if !strings.Contains(strings.ReplaceAll(answer.String(), ",", ""), "5555") {
		t.Errorf("回答中没有正确结果 5555")
	}
}

type city struct {
	Name    string `json:"name" desc:"城市名"`
	Country string `json:"country" desc:"所属国家"`
}

func TestOllamaGenerateNativeSchema(t *testing.T) {
	ag, err := agentkit.New("ollama-structured",
		agentkit.WithLLM(ollamaClient(t, port.LLMCapabilities{NativeJSONSchema: true})))
	if err != nil {
		t.Fatal(err)
	}
	out, err := agentkit.Generate[city](testCtx(t), ag, agentkit.RunRequest{Input: "日本的首都是哪个城市？"})
	if err != nil {
		t.Fatal(err)
	}
	t.Logf("结果：%+v", out)
	if out.Name == "" || out.Country == "" {
		t.Errorf("字段为空：%+v", out)
	}
}

func TestOllamaBreakEarlyThenReuse(t *testing.T) {
	c := ollamaClient(t, port.LLMCapabilities{})
	ctx := testCtx(t)
	req := port.ChatRequest{Messages: []conversation.Message{
		conversation.NewText(conversation.RoleUser, "从 1 数到 200，用逗号分隔。"),
	}}
	for ch, err := range c.Stream(ctx, req) {
		if err != nil {
			t.Fatal(err)
		}
		if ch.TextDelta != "" {
			break // 中途停止，连接应被关闭
		}
	}
	// 停止后同一客户端仍可正常发起下一次请求。
	req.Messages[0] = conversation.NewText(conversation.RoleUser, "回复“好”。")
	got := false
	for ch, err := range c.Stream(ctx, req) {
		if err != nil {
			t.Fatal(err)
		}
		got = got || ch.TextDelta != ""
	}
	if !got {
		t.Error("第二次请求没有输出")
	}
}
