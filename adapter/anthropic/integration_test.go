//go:build integration

package anthropic_test

import (
	"os"
	"testing"

	"go.qbxhub.com/agentkit-go/adapter/anthropic"
	"go.qbxhub.com/agentkit-go/agenttest"
)

// 真实接口测试，配置见 .env.example；未设置密钥时跳过。
func TestLive(t *testing.T) {
	key, model := os.Getenv("ANTHROPIC_API_KEY"), os.Getenv("ANTHROPIC_MODEL")
	if key == "" || model == "" {
		t.Skip("ANTHROPIC_API_KEY / ANTHROPIC_MODEL is not set")
	}
	agenttest.LLMLiveContract{LLM: anthropic.New(anthropic.Config{
		BaseURL: os.Getenv("ANTHROPIC_BASE_URL"), APIKey: key, Model: model,
		Thinking: &anthropic.Thinking{Type: "adaptive", Display: "summarized"},
	})}.Run(t)
}
