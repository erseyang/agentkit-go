package run

import (
	"context"
	"errors"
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
//   - 合并的内容写入失败时，该运行之后的写入都返回这个错误，直到结束事件（见 EventType.Ends）：
//     结束事件照常写入并清除错误，使运行能以失败收尾。
func MergeDeltas(sink EventSink, window time.Duration) EventSink {
	if window <= 0 {
		return sink
	}
	m := &mergingSink{EventSink: sink, window: window, runs: map[string]*mergeBuffer{}}
	if _, ok := sink.(FencedEventSink); ok {
		return &fencedMergingSink{m}
	}
	return m
}

// fencedMergingSink 在底层支持时保留 FencedEventSink 能力。
type fencedMergingSink struct{ *mergingSink }

// AppendFenced 实现 FencedEventSink。增量被缓冲时不检查令牌，写出时才检查。
func (m *fencedMergingSink) AppendFenced(ctx context.Context, ev Event, token int64) (Event, error) {
	return m.append(ctx, ev, token)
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
	token   int64  // pending 的租约令牌，0 表示不带令牌
	text    strings.Builder
	ctx     context.Context
	err     error  // 合并的内容写入失败；非空时占用一个引用，保证不随缓冲一起释放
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
	return m.append(ctx, ev, 0)
}

// write 写入底层；token 非 0 时底层一定实现了 FencedEventSink。
func (m *mergingSink) write(ctx context.Context, ev Event, token int64) (Event, error) {
	if token != 0 {
		return m.EventSink.(FencedEventSink).AppendFenced(ctx, ev, token)
	}
	return m.EventSink.Append(ctx, ev)
}

func (m *mergingSink) append(ctx context.Context, ev Event, token int64) (Event, error) {
	b := m.acquire(ev.RunID)
	defer m.release(ev.RunID, b)
	b.mu.Lock()
	defer b.mu.Unlock()

	if ev.Type != EventTextDelta && ev.Type != EventReasoningDelta {
		m.flush(b)
		if b.err != nil {
			if !ev.Type.Ends() {
				return ev, b.err
			}
			b.err = nil
			m.release(ev.RunID, b)
		}
		return m.write(ctx, ev, token)
	}
	if p := b.pending; p != nil && (p.Type != ev.Type || p.Agent != ev.Agent || p.Step != ev.Step || b.token != token) {
		m.flush(b)
	}
	if b.err != nil {
		return ev, b.err
	}
	b.text.WriteString(ev.Delta)
	if b.pending == nil {
		first := ev
		first.Delta = ""
		b.pending, b.token, b.ctx = &first, token, context.WithoutCancel(ctx)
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
	// 失去租约不必记录：该执行方之后的写入同样会被拒绝。
	if _, err := m.write(b.ctx, ev, b.token); err != nil && !errors.Is(err, ErrLeaseLost) && b.err == nil {
		b.err = err
		m.acquire(ev.RunID)
	}
}
