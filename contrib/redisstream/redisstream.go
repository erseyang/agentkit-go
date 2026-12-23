// Package redisstream 用 Redis Stream 实现 agentkit 的事件流（run.EventSink），适合多实例部署：
// 任一实例写入后，其他实例上的订阅者立即被唤醒，流式增量也不再写入数据库。
//
//	sink, _ := redisstream.New(rdb, redisstream.Config{})
//	defer sink.Close()
//	stores := store.Stores // contrib/sqlstore 保存运行、审批与会话
//	stores.Events = sink
//	agent, _ := agentkit.New("support", agentkit.WithStores(stores))
//
// 要求 Redis 6.2 以上，并设置 maxmemory-policy noeviction：事件被淘汰后无法恢复。
package redisstream

import (
	"context"
	"crypto/rand"
	_ "embed"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/redis/go-redis/v9"

	"go.qbxhub.com/agentkit-go/core/run"
)

// 默认配置。
const (
	DefaultPrefix       = "agentkit:"
	DefaultRetention    = 24 * time.Hour
	DefaultPollInterval = time.Second
)

var (
	// ErrEventsLost 表示 Redis 中该运行此前的事件已丢失（被淘汰、清空，或故障切换后回退），
	// 不能接着写入。只有结束事件仍可写入，使运行能够收尾。
	ErrEventsLost = errors.New("redisstream: earlier events of the run are missing")
	// ErrClosed 表示 Sink 已关闭。
	ErrClosed = errors.New("redisstream: sink is closed")
)

// Config 是 Sink 的配置。
type Config struct {
	// Prefix 是全部键与通知频道的前缀，默认 "agentkit:"。共用一份数据的实例必须一致。
	Prefix string
	// Retention 是运行结束后事件的保留时长，默认 24 小时，由 Redis 自动清理。
	// 执行中与等待审批的运行不过期。
	Retention time.Duration
	// PollInterval 是唤醒通知丢失时（如订阅连接正在重连）的兜底检查间隔，默认 1 秒。
	PollInterval time.Duration
}

// Sink 是 Redis Stream 事件流，并发安全。用完后调用 Close。
type Sink struct {
	rdb  redis.UniversalClient
	cfg  Config
	hub  hub
	ctx  context.Context
	stop context.CancelFunc

	subMu  sync.Mutex    // 与 mu 分开：建立订阅需要网络往返，不能阻塞写入
	sub    *redis.PubSub // 首次 Wait 时建立，全部等待者共用一个连接
	closed bool

	mu    sync.Mutex
	known map[string]uint64 // 本实例执行中的运行已写到的序号，用于发现 Redis 回退
}

var _ run.FencedEventSink = (*Sink)(nil)

// New 创建 Sink。rdb 由调用方创建和关闭，不会在此时连接 Redis。
func New(rdb redis.UniversalClient, cfg Config) (*Sink, error) {
	if rdb == nil {
		return nil, errors.New("redisstream: client is nil")
	}
	if cfg.Prefix == "" {
		cfg.Prefix = DefaultPrefix
	}
	if strings.ContainsAny(cfg.Prefix, "{}") {
		return nil, errors.New("redisstream: Prefix must not contain { or }")
	}
	if cfg.Retention == 0 {
		cfg.Retention = DefaultRetention
	}
	if cfg.PollInterval == 0 {
		cfg.PollInterval = DefaultPollInterval
	}
	if cfg.Retention < time.Second || cfg.PollInterval < 0 {
		return nil, errors.New("redisstream: Retention must be at least 1s and PollInterval must not be negative")
	}
	ctx, stop := context.WithCancel(context.Background())
	return &Sink{rdb: rdb, cfg: cfg, ctx: ctx, stop: stop, known: map[string]uint64{}}, nil
}

// Close 断开通知订阅，等待中的 Wait 返回 ErrClosed。不关闭 rdb。
func (s *Sink) Close() error {
	s.stop()
	s.subMu.Lock()
	defer s.subMu.Unlock()
	if s.closed {
		return nil
	}
	s.closed = true
	if s.sub != nil {
		return s.sub.Close()
	}
	return nil
}

// 键中的 {runID} 使同一运行的两个键落在 Redis Cluster 的同一个槽。
func (s *Sink) streamKey(runID string) string { return s.cfg.Prefix + "{" + runID + "}:events" }
func (s *Sink) metaKey(runID string) string   { return s.cfg.Prefix + "{" + runID + "}:meta" }
func (s *Sink) channel() string               { return s.cfg.Prefix + "wake" }

//go:embed append.lua
var appendSource string

var appendScript = redis.NewScript(appendSource)

// Append 实现 run.EventSink。
func (s *Sink) Append(ctx context.Context, ev run.Event) (run.Event, error) {
	return s.append(ctx, ev, 0)
}

// AppendFenced 实现 run.FencedEventSink。
func (s *Sink) AppendFenced(ctx context.Context, ev run.Event, token int64) (run.Event, error) {
	return s.append(ctx, ev, token)
}

func (s *Sink) append(ctx context.Context, ev run.Event, token int64) (run.Event, error) {
	ev.Seq = 0 // 以条目 ID 为准
	data, err := json.Marshal(ev)
	if err != nil {
		return ev, fmt.Errorf("redisstream: append event: %w", err)
	}
	// 客户端在网络错误后会重发命令，而前一次可能已经生效：脚本据 nonce 识别重发，不重复写入。
	var nonce [9]byte
	_, _ = rand.Read(nonce[:])

	s.mu.Lock()
	known := s.known[ev.RunID]
	s.mu.Unlock()
	terminal := ev.Type.Ends() && ev.Type != run.EventRunWaiting
	// 运行结束后才到达的事件（Async 审批）：若事件已过期清理，不能留下永不过期的键。
	late := ev.Type == run.EventApprovalDecided || ev.Type == run.EventToolResult && token == 0
	res, err := appendScript.Run(ctx, s.rdb, []string{s.streamKey(ev.RunID), s.metaKey(ev.RunID)},
		token, hex.EncodeToString(nonce[:]), known,
		flag(ev.Type.Ends()), flag(terminal), flag(late), flag(ev.Type == run.EventRunResumed),
		data, s.cfg.Retention.Milliseconds(), s.channel(), ev.RunID).Int64()
	if err != nil {
		return ev, fmt.Errorf("redisstream: append event: %w", err)
	}
	switch res {
	case -1:
		s.track(ev.RunID, 0)
		return ev, run.ErrLeaseLost
	case -2:
		return ev, ErrEventsLost
	}
	ev.Seq = uint64(res)
	if ev.Type.Ends() {
		s.track(ev.RunID, 0)
	} else if token != 0 {
		s.track(ev.RunID, ev.Seq)
	}
	s.hub.notify(ev.RunID)
	return ev, nil
}

// track 记录执行中的运行已写到的序号；seq 为 0 时清除。
func (s *Sink) track(runID string, seq uint64) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if seq == 0 {
		delete(s.known, runID)
	} else if seq > s.known[runID] {
		s.known[runID] = seq
	}
}

func flag(b bool) int {
	if b {
		return 1
	}
	return 0
}

// Read 实现 run.EventSink。
func (s *Sink) Read(ctx context.Context, runID string, afterSeq uint64, limit int) ([]run.Event, error) {
	start := strconv.FormatUint(afterSeq+1, 10) + "-0"
	var msgs []redis.XMessage
	var err error
	if limit > 0 {
		msgs, err = s.rdb.XRangeN(ctx, s.streamKey(runID), start, "+", int64(limit)).Result()
	} else {
		msgs, err = s.rdb.XRange(ctx, s.streamKey(runID), start, "+").Result()
	}
	if err != nil {
		return nil, fmt.Errorf("redisstream: read events: %w", err)
	}
	var out []run.Event
	for _, m := range msgs {
		data, _ := m.Values["data"].(string)
		var ev run.Event
		if err := json.Unmarshal([]byte(data), &ev); err != nil {
			return nil, fmt.Errorf("redisstream: decode event %s of run %s: %w", m.ID, runID, err)
		}
		id, _, _ := strings.Cut(m.ID, "-")
		if ev.Seq, err = strconv.ParseUint(id, 10, 64); err != nil {
			return nil, fmt.Errorf("redisstream: unexpected entry ID %q of run %s", m.ID, runID)
		}
		out = append(out, ev)
	}
	return out, nil
}

// Wait 实现 run.EventSink。任一实例写入都会立即唤醒；Redis 不可用时返回错误。
func (s *Sink) Wait(ctx context.Context, runID string, afterSeq uint64) error {
	if err := s.subscribe(ctx); err != nil {
		return err
	}
	timer := time.NewTimer(s.cfg.PollInterval)
	defer timer.Stop()
	for {
		// 先登记再查询，避免漏掉两者之间的写入。
		woken, leave := s.hub.join(runID)
		last, err := s.rdb.HGet(ctx, s.metaKey(runID), "seq").Uint64()
		if err != nil && !errors.Is(err, redis.Nil) {
			leave()
			if ctx.Err() != nil {
				return ctx.Err()
			}
			return fmt.Errorf("redisstream: wait for events: %w", err)
		}
		if last > afterSeq {
			leave()
			return nil
		}
		timer.Reset(s.cfg.PollInterval)
		select {
		case <-woken:
		case <-timer.C:
		case <-ctx.Done():
			err = ctx.Err()
		case <-s.ctx.Done():
			err = ErrClosed
		}
		leave()
		if err != nil && !errors.Is(err, redis.Nil) {
			return err
		}
	}
}

// subscribe 在首次等待时订阅通知频道。之后断线由客户端自动重连并重新订阅。
func (s *Sink) subscribe(ctx context.Context) error {
	s.subMu.Lock()
	defer s.subMu.Unlock()
	if s.closed {
		return ErrClosed
	}
	if s.sub != nil {
		return nil
	}
	sub := s.rdb.Subscribe(s.ctx, s.channel())
	if _, err := sub.Receive(ctx); err != nil { // 确认订阅已生效
		_ = sub.Close()
		if ctx.Err() != nil {
			return ctx.Err()
		}
		return fmt.Errorf("redisstream: subscribe: %w", err)
	}
	s.sub = sub
	go func() {
		for msg := range sub.ChannelWithSubscriptions() {
			switch m := msg.(type) {
			case *redis.Message:
				s.hub.notify(m.Payload)
			case *redis.Subscription: // 重新订阅成功：断线期间可能漏掉通知
				s.hub.notifyAll()
			}
		}
	}()
	return nil
}

// hub 在进程内通知等待某个运行的读取者。零值可用。
type hub struct {
	mu   sync.Mutex
	runs map[string]*topic
}

type topic struct {
	ch      chan struct{} // 有新事件时关闭
	waiters int
}

func (h *hub) join(runID string) (<-chan struct{}, func()) {
	h.mu.Lock()
	defer h.mu.Unlock()
	t := h.runs[runID]
	if t == nil {
		t = &topic{ch: make(chan struct{})}
		if h.runs == nil {
			h.runs = map[string]*topic{}
		}
		h.runs[runID] = t
	}
	t.waiters++
	return t.ch, func() {
		h.mu.Lock()
		defer h.mu.Unlock()
		if t.waiters--; t.waiters == 0 && h.runs[runID] == t {
			delete(h.runs, runID)
		}
	}
}

func (h *hub) notify(runID string) {
	h.mu.Lock()
	defer h.mu.Unlock()
	if t := h.runs[runID]; t != nil {
		close(t.ch)
		delete(h.runs, runID)
	}
}

func (h *hub) notifyAll() {
	h.mu.Lock()
	defer h.mu.Unlock()
	for id, t := range h.runs {
		close(t.ch)
		delete(h.runs, id)
	}
}
