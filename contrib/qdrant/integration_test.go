//go:build integration

package qdrant

import (
	"context"
	"fmt"
	"net/http"
	"os"
	"testing"
	"time"

	"go.qbxhub.com/agentkit-go/agenttest"
)

// 真实 Qdrant（1.10+）。配置（可写在仓库根目录 .env，make contrib-integration 会加载）：
//
//	QDRANT_URL      如 http://127.0.0.1:6333
//	QDRANT_API_KEY  可选
//
// 本地可用：docker run -d --rm -p 127.0.0.1:6333:6333 qdrant/qdrant
// 每个用例使用独立的临时集合，结束后删除。

func TestIntegrationContract(t *testing.T) {
	u := os.Getenv("QDRANT_URL")
	if u == "" {
		t.Skip("QDRANT_URL not set")
	}
	s, err := New(Config{URL: u, APIKey: os.Getenv("QDRANT_API_KEY"), Collection: fmt.Sprintf("agentkit_it_%d", time.Now().UnixNano()), Dimensions: 8})
	if err != nil {
		t.Fatal(err)
	}
	ctx := context.Background()
	if err := s.EnsureCollection(ctx); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = s.do(context.Background(), http.MethodDelete, s.path(""), nil, nil) })
	if err := s.CreateMetadataIndex(ctx, "tenant", "lang"); err != nil {
		t.Fatal(err)
	}
	agenttest.VectorStoreContract{Store: s, Dim: 8}.Run(t)
}
