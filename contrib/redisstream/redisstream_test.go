package redisstream

import (
	"context"
	"errors"
	"fmt"
	"net"
	"sync/atomic"
	"testing"
	"time"

	"github.com/alicebob/miniredis/v2"
	"github.com/redis/go-redis/v9"

	agentkit "go.qbxhub.com/agentkit-go"
	"go.qbxhub.com/agentkit-go/agenttest"
	"go.qbxhub.com/agentkit-go/core/run"
)

var ctx = context.Background()

func open(t testing.TB, addr string, cfg Config) *Sink {
	t.Helper()
	rdb := redis.NewClient(&redis.Options{Addr: addr, MaxRetries: 2, DialTimeout: time.Second})
	s, err := New(rdb, cfg)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { s.Close(); rdb.Close() })
	return s
}

// noPoll 关闭兜底轮询，证明唤醒来自通知。
var noPoll = Config{PollInterval: time.Hour}

func add(t testing.TB, s *Sink, id string, typ run.EventType, token int64) (run.Event, error) {
	t.Helper()
	return s.AppendFenced(ctx, run.Event{RunID: id, Type: typ}, token)
}

func mustAdd(t testing.TB, s *Sink, id string, typ run.EventType, token int64) run.Event {
	t.Helper()
	ev, err := add(t, s, id, typ, token)
	if err != nil {
		t.Fatal(err)
	}
	return ev
}

func TestContract(t *testing.T) {
	srv := miniredis.RunT(t)
	agenttest.EventSinkContract{Sink: open(t, srv.Addr(), noPoll), Peer: open(t, srv.Addr(), noPoll), WakeWithin: time.Second}.Run(t)
}

func TestRetention(t *testing.T) {
	srv := miniredis.RunT(t)
	s := open(t, srv.Addr(), Config{Retention: time.Minute})
	count := func(id string) int {
		evs, err := s.Read(ctx, id, 0, 0)
		if err != nil {
			t.Fatal(err)
		}
		return len(evs)
	}
	for _, id := range []string{"done", "waiting", "running"} {
		mustAdd(t, s, id, run.EventRunStarted, 1)
	}
	mustAdd(t, s, "waiting", run.EventRunWaiting, 1)
	mustAdd(t, s, "done", run.EventRunCompleted, 1)
	srv.FastForward(50 * time.Second)
	mustAdd(t, s, "done", run.EventApprovalDecided, 0) // 结束后到达的事件重新计时
	srv.FastForward(50 * time.Second)
	if count("done") != 3 {
		t.Errorf("done = %d events before retention", count("done"))
	}
	srv.FastForward(24 * time.Hour)
	if count("done") != 0 || count("waiting") != 2 || count("running") != 1 {
		t.Errorf("done %d, waiting %d, running %d", count("done"), count("waiting"), count("running"))
	}
	mustAdd(t, s, "done", run.EventToolResult, 0) // 清理之后才到达：也要能过期
	srv.FastForward(2 * time.Minute)
	for _, k := range srv.Keys() {
		if k == s.streamKey("done") || k == s.metaKey("done") {
			t.Errorf("key %s leaked", k)
		}
	}
}

// 事件在执行中丢失（淘汰、清空、故障切换回退）时返回错误；结束事件仍可写入且序号不回退。
func TestLostEvents(t *testing.T) {
	for name, damage := range map[string]func(*miniredis.Miniredis, *Sink){
		"flushed":          func(m *miniredis.Miniredis, _ *Sink) { m.FlushAll() },
		"stream evicted":   func(m *miniredis.Miniredis, s *Sink) { m.Del(s.streamKey("r")) },
		"metadata evicted": func(m *miniredis.Miniredis, s *Sink) { m.Del(s.metaKey("r")) },
	} {
		t.Run(name, func(t *testing.T) {
			srv := miniredis.RunT(t)
			s := open(t, srv.Addr(), Config{})
			mustAdd(t, s, "r", run.EventRunStarted, 1)
			mustAdd(t, s, "r", run.EventStepCompleted, 1)
			damage(srv, s)
			for range 2 {
				if _, err := add(t, s, "r", run.EventStepCompleted, 1); !errors.Is(err, ErrEventsLost) {
					t.Fatalf("err = %v", err)
				}
			}
			if ev := mustAdd(t, s, "r", run.EventRunFailed, 1); ev.Seq != 3 {
				t.Errorf("final event seq = %d, want 3", ev.Seq)
			}
		})
	}
	s := open(t, miniredis.RunT(t).Addr(), Config{})
	if _, err := add(t, s, "x", run.EventRunResumed, 2); !errors.Is(err, ErrEventsLost) {
		t.Errorf("resume without earlier events: %v", err)
	}
}

// dropReplies 在脚本执行后丢掉前 n 次应答，模拟写入已生效但客户端没有收到结果。
type dropReplies struct{ n atomic.Int32 }

func (d *dropReplies) DialHook(next redis.DialHook) redis.DialHook { return next }
func (d *dropReplies) ProcessPipelineHook(next redis.ProcessPipelineHook) redis.ProcessPipelineHook {
	return next
}
func (d *dropReplies) ProcessHook(next redis.ProcessHook) redis.ProcessHook {
	return func(ctx context.Context, cmd redis.Cmder) error {
		err := next(ctx, cmd)
		if err == nil && cmd.Name() == "evalsha" && d.n.Add(-1) >= 0 {
			err = next(ctx, cmd) // 客户端重发同一条命令
		}
		return err
	}
}

func TestResentCommandIsNotDuplicated(t *testing.T) {
	srv := miniredis.RunT(t)
	s := open(t, srv.Addr(), Config{})
	mustAdd(t, s, "r", run.EventRunStarted, 1)
	drop := &dropReplies{}
	drop.n.Store(1000)
	s.rdb.(*redis.Client).AddHook(drop)
	for i := range 40 {
		if ev := mustAdd(t, s, "r", run.EventStepCompleted, 1); ev.Seq != uint64(i+2) {
			t.Fatalf("event %d has seq %d", i, ev.Seq)
		}
	}
	if evs, _ := s.Read(ctx, "r", 0, 0); len(evs) != 41 {
		t.Errorf("%d events, want 41", len(evs))
	}
}

func TestUnavailable(t *testing.T) {
	srv := miniredis.RunT(t)
	s, idle := open(t, srv.Addr(), Config{PollInterval: 20 * time.Millisecond}), open(t, srv.Addr(), Config{})
	mustAdd(t, s, "r", run.EventRunStarted, 1)
	waiting := make(chan error, 1)
	go func() { waiting <- s.Wait(ctx, "r", 1) }()
	time.Sleep(50 * time.Millisecond)
	srv.Close()
	tctx, cancel := context.WithTimeout(ctx, 20*time.Second)
	defer cancel()
	_, appendErr := s.AppendFenced(tctx, run.Event{RunID: "r", Type: run.EventStepCompleted}, 1)
	_, readErr := s.Read(tctx, "r", 0, 0)
	for name, err := range map[string]error{"append": appendErr, "read": readErr, "wait": <-waiting, "first wait": idle.Wait(tctx, "r", 1)} {
		var ne net.Error
		if err == nil || !errors.As(err, &ne) || tctx.Err() != nil {
			t.Errorf("%s: %v", name, err)
		}
	}
	// 恢复后可继续使用，订阅自动重建。
	if err := srv.Restart(); err != nil {
		t.Fatal(err)
	}
	go func() { waiting <- s.Wait(tctx, "r", 1) }()
	time.Sleep(20 * time.Millisecond)
	mustAdd(t, idle, "r", run.EventStepCompleted, 1)
	if err := <-waiting; err != nil {
		t.Errorf("wait after restart: %v", err)
	}
	go func() { waiting <- s.Wait(ctx, "r", 99) }()
	time.Sleep(20 * time.Millisecond)
	s.Close()
	if err := <-waiting; !errors.Is(err, ErrClosed) {
		t.Errorf("wait after close: %v", err)
	}
}

// 端到端：一个实例执行，另一个实例订阅；Redis 中断时运行停止，不继续执行工具。
func TestAgent(t *testing.T) {
	srv := miniredis.RunT(t)
	stores := agentkit.Stores{Runs: run.NewMemoryRepository()}
	var calls atomic.Int32
	agent := func(outage bool) *agentkit.Agent {
		st := stores
		st.Events = open(t, srv.Addr(), noPoll)
		tool := agentkit.NewTool("t", "", func(context.Context, struct{}) (string, error) {
			calls.Add(1)
			if outage {
				srv.SetError("LOADING redis is starting")
				time.AfterFunc(100*time.Millisecond, func() { srv.SetError("") })
			}
			return "ok", nil
		})
		call := agenttest.ToolReply(agenttest.Call("c", "t", struct{}{}))
		a, err := agentkit.New("a", agentkit.WithStores(st), agentkit.WithTools(tool), agentkit.WithDeltaMerging(time.Millisecond),
			agentkit.WithLLM(agenttest.NewMockScriptedLLM(call, call, agenttest.TextReply("完成"))))
		if err != nil {
			t.Fatal(err)
		}
		return a
	}
	for _, outage := range []bool{false, true} {
		t.Run(fmt.Sprintf("outage=%v", outage), func(t *testing.T) {
			calls.Store(0)
			id, err := agent(outage).Start(ctx, agentkit.RunRequest{Input: "q"})
			if err != nil {
				t.Fatal(err)
			}
			tctx, cancel := context.WithTimeout(ctx, 10*time.Second)
			defer cancel()
			other, last := agent(false), agentkit.StreamEvent{}
			for last.Type == "" || !last.Type.Ends() {
				for ev, err := range other.Subscribe(tctx, id, last.Seq) {
					if ev.Type == "" || ev.Type == agentkit.EventHeartbeat {
						if tctx.Err() != nil {
							t.Fatal(err)
						}
						continue // 订阅也遇到中断：从最后的序号重试
					}
					if ev.Seq != last.Seq+1 {
						t.Errorf("seq %d after %d", ev.Seq, last.Seq)
					}
					last = ev
				}
			}
			if !outage && (last.Type != agentkit.EventRunCompleted || calls.Load() != 2) {
				t.Errorf("last = %+v, calls = %d", last, calls.Load())
			}
			if outage && (last.Code != run.CodeEventStore || calls.Load() != 1) {
				t.Errorf("last = %+v, calls = %d", last, calls.Load())
			}
		})
	}
}

func TestConfig(t *testing.T) {
	rdb := redis.NewClient(&redis.Options{})
	defer rdb.Close()
	if _, err := New(nil, Config{}); err == nil {
		t.Error("nil client accepted")
	}
	for _, c := range []Config{{Prefix: "a{b"}, {Retention: time.Millisecond}, {PollInterval: -1}} {
		if _, err := New(rdb, c); err == nil {
			t.Errorf("%+v accepted", c)
		}
	}
}
