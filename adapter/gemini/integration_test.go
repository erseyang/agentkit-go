//go:build integration

package gemini_test

import (
	"context"
	"os"
	"testing"

	"go.qbxhub.com/agentkit-go/adapter/gemini"
	"go.qbxhub.com/agentkit-go/agenttest"
	"go.qbxhub.com/agentkit-go/port"
)

// 真实接口测试，配置见 .env.example；未设置密钥时跳过。
func TestLive(t *testing.T) {
	key, model := os.Getenv("GEMINI_API_KEY"), os.Getenv("GEMINI_MODEL")
	if key == "" || model == "" {
		t.Skip("GEMINI_API_KEY / GEMINI_MODEL is not set")
	}
	agenttest.LLMLiveContract{LLM: gemini.New(gemini.Config{
		BaseURL: os.Getenv("GEMINI_BASE_URL"), APIKey: key, Model: model,
	})}.Run(t)
}

func TestLiveEmbedder(t *testing.T) {
	key, model := os.Getenv("GEMINI_API_KEY"), os.Getenv("GEMINI_EMBED_MODEL")
	if key == "" || model == "" {
		t.Skip("GEMINI_API_KEY / GEMINI_EMBED_MODEL is not set")
	}
	e, err := gemini.NewEmbedder(gemini.EmbedderConfig{
		BaseURL: os.Getenv("GEMINI_BASE_URL"), APIKey: key, Model: model, Dimensions: 768,
	})
	if err != nil {
		t.Fatal(err)
	}
	docs, err := e.Embed(context.Background(), []string{"猫是常见的宠物。", "今天股市大幅上涨。"}, port.EmbedDocument)
	if err != nil {
		t.Fatal(err)
	}
	query, err := e.Embed(context.Background(), []string{"养什么宠物好"}, port.EmbedQuery)
	if err != nil {
		t.Fatal(err)
	}
	dot := func(a, b []float32) (s float32) {
		for i := range a {
			s += a[i] * b[i]
		}
		return
	}
	if len(docs) != 2 || len(docs[0]) != 768 {
		t.Fatalf("got %d vectors of %d dimensions", len(docs), len(docs[0]))
	}
	if related, other := dot(query[0], docs[0]), dot(query[0], docs[1]); related <= other {
		t.Errorf("similarity: related = %f, unrelated = %f", related, other)
	}
}
