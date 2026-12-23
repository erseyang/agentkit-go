//go:build integration

package redisstream

import (
	"fmt"
	"os"
	"testing"
	"time"

	"github.com/redis/go-redis/v9"

	"go.qbxhub.com/agentkit-go/agenttest"
	"go.qbxhub.com/agentkit-go/core/run"
)

// 真实 Redis。配置（可写在仓库根目录 .env，make contrib-integration 会加载）：
//
//	REDISSTREAM_URL  如 redis://127.0.0.1:6379/0
//
// 使用随机前缀，结束后删除该前缀下的键。
func TestIntegrationRedis(t *testing.T) {
	url := os.Getenv("REDISSTREAM_URL")
	if url == "" {
		t.Skip("REDISSTREAM_URL not set")
	}
	opts, err := redis.ParseURL(url)
	if err != nil {
		t.Fatal(err)
	}
	cfg := Config{Prefix: fmt.Sprintf("agentkit-it-%d:", time.Now().UnixNano()), PollInterval: time.Hour, Retention: time.Second}
	connect := func() *Sink {
		rdb := redis.NewClient(opts)
		s, err := New(rdb, cfg)
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { s.Close(); rdb.Close() })
		return s
	}
	s := connect()
	t.Cleanup(func() {
		for it := s.rdb.Scan(ctx, 0, cfg.Prefix+"*", 100).Iterator(); it.Next(ctx); {
			s.rdb.Del(ctx, it.Val())
		}
	})
	agenttest.EventSinkContract{Sink: s, Peer: connect(), WakeWithin: time.Second}.Run(t)

	mustAdd(t, s, "done", run.EventRunStarted, 1)
	mustAdd(t, s, "done", run.EventRunCompleted, 1)
	time.Sleep(1500 * time.Millisecond)
	if evs, err := s.Read(ctx, "done", 0, 0); err != nil || len(evs) != 0 {
		t.Errorf("expired run: %v %v", evs, err)
	}
}
