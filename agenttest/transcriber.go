package agenttest

import (
	"context"
	"errors"
	"fmt"
	"iter"
	"strconv"
	"strings"
	"sync"
	"time"

	"go.qbxhub.com/agentkit-go/core/speech"
	"go.qbxhub.com/agentkit-go/port"
)

// FakeTranscriber 的故障错误。
var (
	ErrFakeDisconnected   = errors.New("agenttest: fake transcriber disconnected")
	ErrFakeSessionExpired = errors.New("agenttest: fake transcriber session duration exceeded")
	ErrFakeStreamClosed   = errors.New("agenttest: fake stream closed")
)

// FakeTranscriber 是脚本化的流式转写服务，用于测试转写会话层：
//
//   - 每收到 SegmentFrames 帧输出一个 final 分段，期间每帧输出 partial；
//   - 分段文本是所含帧的序号（空格分隔），便于校验不丢、不重；
//   - 分段时间相对本连接收到的音频（与真实厂商一致）；
//   - DropAfter[n] = k 让第 n 条连接（从 0 计）在收到 k 帧后断开；
//   - Caps.MaxSessionDuration 非零时，单连接音频超过该时长即报错。
type FakeTranscriber struct {
	Caps          speech.Capabilities
	SegmentFrames int
	DropAfter     map[int]int

	mu      sync.Mutex
	streams []*FakeStream
}

var _ port.Transcriber = (*FakeTranscriber)(nil)

// Capabilities 实现 port.Transcriber。
func (f *FakeTranscriber) Capabilities() speech.Capabilities {
	c := f.Caps
	c.Streaming = true
	if c.SampleRate == 0 {
		c.SampleRate = 16000
	}
	return c
}

// Open 实现 port.Transcriber。
func (f *FakeTranscriber) Open(context.Context, speech.TranscribeConfig) (port.TranscribeStream, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	n := f.SegmentFrames
	if n <= 0 {
		n = 5
	}
	s := &FakeStream{
		index: len(f.streams), segFrames: n, rate: f.Capabilities().SampleRate,
		maxDur: f.Caps.MaxSessionDuration, dropAfter: -1, events: make(chan fakeEvent, 4096),
	}
	if k, ok := f.DropAfter[s.index]; ok {
		s.dropAfter = k
	}
	f.streams = append(f.streams, s)
	return s, nil
}

// Streams 返回已打开的连接（用于断言）。
func (f *FakeTranscriber) Streams() []*FakeStream {
	f.mu.Lock()
	defer f.mu.Unlock()
	return append([]*FakeStream(nil), f.streams...)
}

type fakeEvent struct {
	ev  speech.TranscriptEvent
	err error
}

// FakeStream 是 FakeTranscriber 的一条连接。
type FakeStream struct {
	index     int
	segFrames int
	rate      int
	maxDur    time.Duration
	dropAfter int

	mu       sync.Mutex
	received []uint64 // 本连接收到的帧序号
	dur      time.Duration
	pending  []uint64
	segStart time.Duration
	segN     int
	acked    uint64
	done     bool
	events   chan fakeEvent
}

// Received 返回本连接收到的帧序号。
func (s *FakeStream) Received() []uint64 {
	s.mu.Lock()
	defer s.mu.Unlock()
	return append([]uint64(nil), s.received...)
}

// Send 实现 port.TranscribeStream。
func (s *FakeStream) Send(_ context.Context, fr speech.AudioFrame) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.done {
		return ErrFakeStreamClosed
	}
	s.received = append(s.received, fr.Seq)
	if s.dropAfter >= 0 && len(s.received) > s.dropAfter {
		s.fail(ErrFakeDisconnected)
		return ErrFakeDisconnected
	}
	frameDur := time.Duration(len(fr.PCM16)/2) * time.Second / time.Duration(s.rate)
	if s.maxDur > 0 && s.dur+frameDur > s.maxDur {
		s.fail(ErrFakeSessionExpired)
		return ErrFakeSessionExpired
	}
	if len(s.pending) == 0 {
		s.segStart = s.dur
	}
	s.dur += frameDur
	s.pending = append(s.pending, fr.Seq)
	s.acked = fr.Seq
	if len(s.pending) >= s.segFrames {
		s.emitSegment(true)
	} else {
		s.emitSegment(false)
	}
	return nil
}

func (s *FakeStream) emitSegment(final bool) {
	words := make([]string, len(s.pending))
	for i, q := range s.pending {
		words[i] = strconv.FormatUint(q, 10)
	}
	typ := speech.TranscriptPartial
	if final {
		typ = speech.TranscriptFinal
	}
	s.events <- fakeEvent{ev: speech.TranscriptEvent{Type: typ, Segment: speech.Segment{
		ID: fmt.Sprintf("seg-%d", s.segN), Start: s.segStart, End: s.dur,
		Text: strings.Join(words, " "), Final: final,
	}}}
	if final {
		s.pending = nil
		s.segN++
	}
}

func (s *FakeStream) fail(err error) {
	s.done = true
	s.events <- fakeEvent{err: err}
	close(s.events)
}

// Events 实现 port.TranscribeStream。
func (s *FakeStream) Events() iter.Seq2[speech.TranscriptEvent, error] {
	return func(yield func(speech.TranscriptEvent, error) bool) {
		for e := range s.events {
			if !yield(e.ev, e.err) {
				return
			}
		}
	}
}

// LastAckedSeq 实现 port.TranscribeStream。
func (s *FakeStream) LastAckedSeq() uint64 {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.acked
}

// Close 实现 port.TranscribeStream：把未完结的音频输出为 final，然后结束事件流。
func (s *FakeStream) Close(context.Context) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.done {
		return nil
	}
	if len(s.pending) > 0 {
		s.emitSegment(true)
	}
	s.done = true
	s.events <- fakeEvent{ev: speech.TranscriptEvent{Type: speech.TranscriptClosed}}
	close(s.events)
	return nil
}
