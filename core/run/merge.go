package run

import (
	"context"
	"strings"
	"sync"
	"time"
)

// MergeDeltas 包装 sink：把同一运行在 window 内连续的 text_delta / reasoning_delta 合并成
// 一条事件写入，减少写入次数。window <= 0 时原样返回 sink。
//
//   - 只合并类型、Agent 与步数都相同的相邻增量；合并后的事件沿用第一条的时间；
//   - 其他事件写入前，先写出该运行已合并的内容，保证顺序；
//   - 增量的 Append 立即返回，返回的事件 Seq 为 0（尚未写入）；
//   - 合并的内容写入失败时被丢弃，不影响后续事件（完整文本仍在终态事件的 Message 中）。
func MergeDeltas(sink EventSink, window time.Duration) EventSink {
	if window <= 0 {
		return sink
	}
	return &mergingSink{EventSink: sink, window: window, runs: map[string]*mergeBuffer{}}
}

type mergingSink struct {
	EventSink // Read / Wait 直接使用底层实现
	window    time.Duration

	mu   sync.Mutex
	runs map[string]*mergeBuffer
}

// mergeBuffer 是一个运行待写出的增量。mu 在写入底层期间也持有，以保证同一运行的写入顺序。
type mergeBuffer struct {
	refs int // 由 mergingSink.mu 保护；有待写内容时计时器占用一个引用

	mu      sync.Mutex
	pending *Event // 不含 Delta，正文在 text 中
	text    strings.Builder
	ctx     context.Context
	batch   uint64 // 每次写出后递增，让过期的计时器失效
}

func (m *mergingSink) acquire(runID string) *mergeBuffer {
	m.mu.Lock()
	defer m.mu.Unlock()
	b, ok := m.runs[runID]
	if !ok {
		b = &mergeBuffer{}
		m.runs[runID] = b
	}
	b.refs++
	return b
}

func (m *mergingSink) release(runID string, b *mergeBuffer) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if b.refs--; b.refs == 0 {
		delete(m.runs, runID)
	}
}

// Append 实现 EventSink。
func (m *mergingSink) Append(ctx context.Context, ev Event) (Event, error) {
	b := m.acquire(ev.RunID)
	defer m.release(ev.RunID, b)
	b.mu.Lock()
	defer b.mu.Unlock()

	if ev.Type != EventTextDelta && ev.Type != EventReasoningDelta {
		m.flush(b)
		return m.EventSink.Append(ctx, ev)
	}
	if p := b.pending; p != nil && (p.Type != ev.Type || p.Agent != ev.Agent || p.Step != ev.Step) {
		m.flush(b)
	}
	b.text.WriteString(ev.Delta)
	if b.pending == nil {
		first := ev
		first.Delta = ""
		b.pending, b.ctx = &first, context.WithoutCancel(ctx)
		batch := b.batch
		m.acquire(ev.RunID) // 计时器持有引用，直到触发
		time.AfterFunc(m.window, func() {
			defer m.release(ev.RunID, b)
			b.mu.Lock()
			defer b.mu.Unlock()
			if b.batch == batch {
				m.flush(b)
			}
		})
	}
	ev.Seq = 0
	return ev, nil
}

// flush 写出已合并的内容。调用方持有 b.mu。
func (m *mergingSink) flush(b *mergeBuffer) {
	if b.pending == nil {
		return
	}
	ev := *b.pending
	ev.Delta = b.text.String()
	b.pending = nil
	b.text.Reset()
	b.batch++
	_, _ = m.EventSink.Append(b.ctx, ev)
}
