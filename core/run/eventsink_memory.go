package run

import (
	"context"
	"sync"
	"time"
)

// DefaultRetention 是已结束运行的事件保留时长。
const DefaultRetention = time.Hour

// MemoryEventSink 是 EventSink 的内存实现。
//
// 已结束（完成 / 失败 / 取消 / 过期）的运行在最后一条事件之后保留 Retention，
// 之后在后续写入时被清理；挂起等待审批的运行不会被清理。
type MemoryEventSink struct {
	// Retention 为 0 时使用 DefaultRetention。
	Retention time.Duration

	mu        sync.Mutex
	streams   map[string]*stream
	lastSweep time.Time
	now       func() time.Time
}

type stream struct {
	events  []Event
	notify  chan struct{} // 有新事件时关闭并替换
	last    time.Time
	settled bool  // 最后一条事件是终态
	fence   int64 // 见过的最大租约令牌
}

// NewMemoryEventSink 创建内存事件存储。
func NewMemoryEventSink() *MemoryEventSink {
	return &MemoryEventSink{streams: map[string]*stream{}, now: time.Now}
}

var _ FencedEventSink = (*MemoryEventSink)(nil)

func (m *MemoryEventSink) get(runID string) *stream {
	s, ok := m.streams[runID]
	if !ok {
		s = &stream{notify: make(chan struct{})}
		m.streams[runID] = s
	}
	return s
}

// Append 实现 EventSink。
func (m *MemoryEventSink) Append(_ context.Context, ev Event) (Event, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.append(ev), nil
}

// AppendFenced 实现 FencedEventSink。
func (m *MemoryEventSink) AppendFenced(_ context.Context, ev Event, token int64) (Event, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	s := m.get(ev.RunID)
	if token < s.fence {
		return ev, ErrLeaseLost
	}
	s.fence = token
	return m.append(ev), nil
}

func (m *MemoryEventSink) append(ev Event) Event {
	now := m.now()
	m.sweep(now)
	s := m.get(ev.RunID)
	ev.Seq = uint64(len(s.events)) + 1
	s.events = append(s.events, ev)
	s.last = now
	s.settled = ev.Type.Ends() && ev.Type != EventRunWaiting
	close(s.notify)
	s.notify = make(chan struct{})
	return ev
}

// Read 实现 EventSink。
func (m *MemoryEventSink) Read(_ context.Context, runID string, afterSeq uint64, limit int) ([]Event, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	s, ok := m.streams[runID]
	if !ok || afterSeq >= uint64(len(s.events)) {
		return nil, nil
	}
	evs := s.events[afterSeq:]
	if limit > 0 && len(evs) > limit {
		evs = evs[:limit]
	}
	return append([]Event(nil), evs...), nil
}

// Wait 实现 EventSink。
func (m *MemoryEventSink) Wait(ctx context.Context, runID string, afterSeq uint64) error {
	for {
		m.mu.Lock()
		s := m.get(runID)
		if uint64(len(s.events)) > afterSeq {
			m.mu.Unlock()
			return nil
		}
		ch := s.notify
		m.mu.Unlock()
		select {
		case <-ch:
		case <-ctx.Done():
			return ctx.Err()
		}
	}
}

// sweep 清理过期的已结束运行，最多每分钟执行一次。调用方持有锁。
func (m *MemoryEventSink) sweep(now time.Time) {
	if now.Sub(m.lastSweep) < time.Minute {
		return
	}
	m.lastSweep = now
	ret := m.Retention
	if ret <= 0 {
		ret = DefaultRetention
	}
	for id, s := range m.streams {
		if s.settled && now.Sub(s.last) > ret {
			delete(m.streams, id)
		}
	}
}
