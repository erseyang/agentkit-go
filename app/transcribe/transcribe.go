// Package transcribe 是流式转写会话层：在厂商长连接之上提供一条“不丢、不重、
// 时间轴单调连续”的转写流。
//
//   - 帧去重：按 AudioFrame.Seq 丢弃弱网重发的重复帧与迟到的旧帧；
//   - 断线续传：连接异常时撤回未完结的 partial，重连后从最后一个 final 的结束时间起
//     重发缓存的音频；已输出的 final 不会重复；
//   - 自动续接：单连接音频接近厂商上限（Capabilities.MaxSessionDuration）时，
//     先关闭旧连接让厂商输出剩余 final，再开新连接续传；
//   - 时间轴：厂商分段时间相对各自连接，会话换算为整条流的时间；帧序号有空洞时
//     补静音，保证换算准确。
//
// 输出的分段 ID 在整条流内唯一，partial 与 final 按 ID 原地替换。
package transcribe

import (
	"context"
	"errors"
	"fmt"
	"iter"
	"sync"
	"time"

	"go.qbxhub.com/agentkit-go/core/speech"
	"go.qbxhub.com/agentkit-go/internal/audio"
	"go.qbxhub.com/agentkit-go/port"
)

// ErrClosed 表示会话已关闭。
var ErrClosed = errors.New("transcribe: session closed")

// errUnexpectedEnd 表示厂商在未被要求关闭时结束了连接。
var errUnexpectedEnd = errors.New("transcribe: stream ended unexpectedly")

// Config 是会话配置。
type Config struct {
	Transcriber port.Transcriber
	Stream      speech.TranscribeConfig
	// MaxReconnects 是连续重连失败的上限，默认 5。
	MaxReconnects int
	// Backoff 返回第 n 次（从 1 计）重连前的等待时间，默认 200ms 起指数增长、上限 5s。
	Backoff func(attempt int) time.Duration
	// RotateAt 是主动续接的单连接音频时长；默认取 MaxSessionDuration 的 90%，
	// 厂商不限时长时不续接。设为负数关闭主动续接（仅靠出错后重连）。
	RotateAt time.Duration
	// MaxBuffer 是为续传缓存的最长音频，默认 2 分钟；超出时丢弃最早的帧。
	MaxBuffer time.Duration
	// SettleTimeout 是连接故障后等待其剩余事件（已产出的 final）的上限，默认 2 秒。
	SettleTimeout time.Duration
}

// Stats 是会话统计。
type Stats struct {
	Frames      int // 收到的帧
	Duplicates  int // 丢弃的重复 / 迟到帧
	Connections int // 打开过的连接数
	Reconnects  int // 因故障重连次数
	Rotations   int // 主动续接次数
	Resent      int // 续传重发的帧
	DroppedTail int // 因缓存超限丢弃的帧
}

// Session 是一条转写会话。Send 可与 Events 消费并发调用；调用方必须持续消费 Events。
type Session struct {
	cfg  Config
	rate int

	in       chan speech.AudioFrame
	closeReq chan struct{}
	out      chan speech.TranscriptEvent
	done     chan struct{}

	closeOnce sync.Once
	mu        sync.Mutex
	err       error
	stats     Stats
	finals    []speech.Segment
}

type conn struct {
	idx      int
	stream   port.TranscribeStream
	base     time.Duration // 本连接第一帧在流中的偏移
	started  bool
	sent     time.Duration // 本连接已发送的音频时长
	partials map[string]string
	failed   bool
	draining bool
}

type connMsg struct {
	idx int
	ev  speech.TranscriptEvent
	err error
	end bool
}

// Open 打开会话：同步建立第一条连接，失败时直接返回错误。
func Open(ctx context.Context, cfg Config) (*Session, error) {
	if cfg.Transcriber == nil {
		return nil, errors.New("transcribe: Transcriber is required")
	}
	caps := cfg.Transcriber.Capabilities()
	if cfg.MaxReconnects <= 0 {
		cfg.MaxReconnects = 5
	}
	if cfg.Backoff == nil {
		cfg.Backoff = func(n int) time.Duration {
			return min(200*time.Millisecond<<min(n-1, 10), 5*time.Second)
		}
	}
	if cfg.RotateAt == 0 && caps.MaxSessionDuration > 0 {
		cfg.RotateAt = caps.MaxSessionDuration * 9 / 10
	}
	if cfg.MaxBuffer <= 0 {
		cfg.MaxBuffer = 2 * time.Minute
	}
	if cfg.SettleTimeout <= 0 {
		cfg.SettleTimeout = 2 * time.Second
	}
	rate := cfg.Stream.SampleRate
	if rate <= 0 {
		rate = audio.TargetRate
	}
	s := &Session{
		cfg: cfg, rate: rate,
		in: make(chan speech.AudioFrame, 256), closeReq: make(chan struct{}),
		out: make(chan speech.TranscriptEvent, 1024), done: make(chan struct{}),
	}
	l := &loop{s: s, msgs: make(chan connMsg, 256), quit: make(chan struct{})}
	first, err := l.open(ctx)
	if err != nil {
		return nil, err
	}
	l.cur = first
	go l.run(ctx)
	return s, nil
}

// Send 提交一帧音频。帧应来自 Input 或带有递增 Seq 与准确 Offset。
func (s *Session) Send(ctx context.Context, fr speech.AudioFrame) error {
	select {
	case <-s.done:
		if err := s.Err(); err != nil {
			return err
		}
		return ErrClosed
	default:
	}
	select {
	case s.in <- fr:
		return nil
	case <-s.done:
		if err := s.Err(); err != nil {
			return err
		}
		return ErrClosed
	case <-ctx.Done():
		return ctx.Err()
	}
}

// Events 返回转写事件流（partial / final / reconnecting / closed）。会话因故障终止时，
// 最后一项携带错误。只能有一个消费者。
func (s *Session) Events() iter.Seq2[speech.TranscriptEvent, error] {
	return func(yield func(speech.TranscriptEvent, error) bool) {
		for ev := range s.out {
			if !yield(ev, nil) {
				return
			}
		}
		if err := s.Err(); err != nil {
			yield(speech.TranscriptEvent{}, err)
		}
	}
}

// Close 发送完已提交的音频后关闭会话，等待厂商输出剩余的 final。
func (s *Session) Close(ctx context.Context) error {
	s.closeOnce.Do(func() { close(s.closeReq) })
	select {
	case <-s.done:
		return s.Err()
	case <-ctx.Done():
		return ctx.Err()
	}
}

// Err 返回导致会话终止的错误（正常关闭时为 nil）。
func (s *Session) Err() error {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.err
}

// Stats 返回会话统计。
func (s *Session) Stats() Stats {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.stats
}

// Transcript 返回目前为止的全部 final 分段（按时间排序）。
func (s *Session) Transcript() []speech.Segment {
	s.mu.Lock()
	defer s.mu.Unlock()
	return append([]speech.Segment(nil), s.finals...)
}

func (s *Session) count(f func(*Stats)) {
	s.mu.Lock()
	f(&s.stats)
	s.mu.Unlock()
}

// loop 在单个协程内持有全部状态。
type loop struct {
	s    *Session
	msgs chan connMsg
	quit chan struct{}
	cur  *conn
	next int
	// unsent 是当前连接无法接收（续接 / 重连中）而只进了缓存的帧数。
	unsent int

	buf          []speech.AudioFrame // 结束时间晚于 lastFinalEnd 的帧
	bufDur       time.Duration
	lastSeq      uint64
	seen         bool
	lastFinalEnd time.Duration
	closing      bool
	autoID       int
}

func (l *loop) open(ctx context.Context) (*conn, error) {
	st, err := l.s.cfg.Transcriber.Open(ctx, l.s.cfg.Stream)
	if err != nil {
		return nil, err
	}
	c := &conn{idx: l.next, stream: st, partials: map[string]string{}}
	l.next++
	l.s.count(func(s *Stats) { s.Connections++ })
	go func() {
		post := func(m connMsg) bool {
			select {
			case l.msgs <- m:
				return true
			case <-l.quit:
				return false
			}
		}
		for ev, err := range st.Events() {
			if !post(connMsg{idx: c.idx, ev: ev, err: err}) || err != nil {
				break
			}
		}
		post(connMsg{idx: c.idx, end: true})
	}()
	return c, nil
}

func (l *loop) run(ctx context.Context) {
	var fatal error
	defer func() { l.finish(fatal) }()
	for {
		select {
		case fr := <-l.s.in:
			if err := l.frame(ctx, fr); err != nil {
				fatal = err
				return
			}
		case m := <-l.msgs:
			stop, err := l.message(ctx, m)
			if err != nil {
				fatal = err
				return
			}
			if stop {
				return
			}
		case <-l.s.closeReq:
			if l.closing {
				continue
			}
			// 先处理 Close 之前已提交的帧。
			for drained := false; !drained; {
				select {
				case fr := <-l.s.in:
					if err := l.frame(ctx, fr); err != nil {
						fatal = err
						return
					}
				default:
					drained = true
				}
			}
			l.closing = true
			if l.cur == nil || l.cur.failed {
				return
			}
			if !l.cur.draining {
				l.drain(ctx)
			}
		case <-ctx.Done():
			fatal = ctx.Err()
			if l.cur != nil {
				go l.cur.stream.Close(context.WithoutCancel(ctx))
			}
			return
		}
	}
}

func (l *loop) frame(ctx context.Context, fr speech.AudioFrame) error {
	l.s.count(func(s *Stats) { s.Frames++ })
	if l.seen && fr.Seq <= l.lastSeq {
		l.s.count(func(s *Stats) { s.Duplicates++ })
		return nil
	}
	l.seen, l.lastSeq = true, fr.Seq
	l.buf = append(l.buf, fr)
	l.bufDur += l.dur(fr)
	for l.bufDur > l.s.cfg.MaxBuffer && len(l.buf) > 1 {
		l.bufDur -= l.dur(l.buf[0])
		l.buf = l.buf[1:]
		l.s.count(func(s *Stats) { s.DroppedTail++ })
	}
	if l.cur == nil || l.cur.draining || l.cur.failed {
		l.unsent++ // 重连 / 续接期间只缓存，新连接建立后重发
		return nil
	}
	if err := l.send(fr); err != nil {
		return l.recover(ctx, err)
	}
	l.maybeRotate(ctx)
	return nil
}

// maybeRotate 在当前连接的音频达到续接阈值时开始续接。
func (l *loop) maybeRotate(ctx context.Context) bool {
	if l.s.cfg.RotateAt > 0 && l.cur.sent >= l.s.cfg.RotateAt && !l.cur.draining {
		l.s.count(func(s *Stats) { s.Rotations++ })
		l.drain(ctx)
		return true
	}
	return false
}

func (l *loop) dur(fr speech.AudioFrame) time.Duration { return audio.Duration(fr.PCM16, l.s.rate) }

// send 把帧发到当前连接；帧偏移超出本连接已发送的音频时补静音，保持时间换算准确。
func (l *loop) send(fr speech.AudioFrame) error {
	c := l.cur
	if !c.started {
		c.started, c.base = true, fr.Offset
	}
	if gap := fr.Offset - (c.base + c.sent); gap > time.Millisecond {
		n := int(int64(gap) * int64(l.s.rate) / int64(time.Second))
		pcm := make([]byte, n*audio.BytesPerSample, n*audio.BytesPerSample+len(fr.PCM16))
		fr.PCM16 = append(pcm, fr.PCM16...)
	}
	if err := c.stream.Send(context.Background(), fr); err != nil {
		return err
	}
	c.sent += l.dur(fr)
	return nil
}

// drain 关闭当前连接并等待厂商输出剩余 final（续接或会话关闭）。
func (l *loop) drain(ctx context.Context) {
	c := l.cur
	if c.draining {
		return
	}
	c.draining = true
	go c.stream.Close(context.WithoutCancel(ctx))
}

func (l *loop) message(ctx context.Context, m connMsg) (stop bool, err error) {
	c := l.cur
	if c == nil || m.idx != c.idx {
		return false, nil // 旧连接的残余消息
	}
	switch {
	case m.end:
		if c.failed {
			return false, nil
		}
		if c.draining {
			// 关闭时：所有音频都已发给这条连接才结束，否则续一条连接把剩余音频发完。
			if l.closing && l.unsent == 0 {
				return true, nil
			}
			if err := l.reopen(ctx); err != nil {
				return false, err
			}
			if l.closing {
				l.drain(ctx)
			}
			return false, nil
		}
		return false, l.recover(ctx, errUnexpectedEnd)
	case m.err != nil:
		if c.failed {
			return false, nil
		}
		return false, l.recover(ctx, m.err)
	}
	l.event(c, m.ev)
	return false, nil
}

// event 把厂商事件换算到整条流的时间与 ID 后输出。
func (l *loop) event(c *conn, ev speech.TranscriptEvent) {
	switch ev.Type {
	case speech.TranscriptPartial, speech.TranscriptFinal:
	default:
		return // 厂商自己的 closed / reconnecting 不外传
	}
	seg := ev.Segment
	id, ok := c.partials[seg.ID]
	if !ok {
		if seg.ID == "" {
			l.autoID++
			id = fmt.Sprintf("%d:auto-%d", c.idx, l.autoID)
		} else {
			id = fmt.Sprintf("%d:%s", c.idx, seg.ID)
		}
		if ev.Type == speech.TranscriptPartial {
			c.partials[seg.ID] = id
		}
	}
	seg.ID = id
	seg.Start += c.base
	seg.End += c.base
	if ev.Type == speech.TranscriptPartial {
		seg.Final = false
		l.emit(speech.TranscriptEvent{Type: speech.TranscriptPartial, Segment: seg})
		return
	}
	delete(c.partials, ev.Segment.ID)
	seg.Final = true
	if seg.End <= l.lastFinalEnd {
		// 续传重叠导致的重复 final：撤回对应的 partial 即可。
		l.emit(speech.TranscriptEvent{Type: speech.TranscriptPartial, Segment: speech.Segment{ID: id, Start: seg.Start, End: seg.Start}})
		return
	}
	seg.Start = max(seg.Start, l.lastFinalEnd)
	l.lastFinalEnd = seg.End
	l.trim()
	l.s.mu.Lock()
	l.s.finals = append(l.s.finals, seg)
	l.s.mu.Unlock()
	l.emit(speech.TranscriptEvent{Type: speech.TranscriptFinal, Segment: seg})
}

// trim 丢弃已被 final 覆盖的缓存帧。
func (l *loop) trim() {
	i := 0
	for i < len(l.buf) && l.buf[i].Offset+l.dur(l.buf[i]) <= l.lastFinalEnd {
		l.bufDur -= l.dur(l.buf[i])
		i++
	}
	l.buf = l.buf[i:]
}

// recover 处理连接故障：收下故障连接已产出的 final，撤回 partial、通知重连、
// 重开连接并续传。
func (l *loop) recover(ctx context.Context, cause error) error {
	c := l.cur
	c.failed = true
	go c.stream.Close(context.WithoutCancel(ctx))
	l.settle(c)
	for _, id := range c.partials {
		l.emit(speech.TranscriptEvent{Type: speech.TranscriptPartial, Segment: speech.Segment{ID: id}})
	}
	l.emit(speech.TranscriptEvent{Type: speech.TranscriptReconnecting, Segment: speech.Segment{Text: cause.Error()}})
	l.s.count(func(s *Stats) { s.Reconnects++ })
	if err := l.reopen(ctx); err != nil {
		return err
	}
	if l.closing {
		l.drain(ctx) // 关闭途中断线：新连接发完剩余音频后立即收尾
	}
	return nil
}

// settle 处理故障连接剩余的事件，直到其事件流结束或超时。
func (l *loop) settle(c *conn) {
	timeout := time.NewTimer(l.s.cfg.SettleTimeout)
	defer timeout.Stop()
	for {
		select {
		case m := <-l.msgs:
			if m.idx != c.idx {
				continue
			}
			if m.end {
				return
			}
			if m.err == nil {
				l.event(c, m.ev)
			}
		case <-timeout.C:
			return
		}
	}
}

// reopen 打开新连接并重发 lastFinalEnd 之后的缓存音频；失败时按退避重试。
// 重发遵守续接阈值：超过时开始续接，其余音频留给下一条连接。
func (l *loop) reopen(ctx context.Context) error {
	var last error
	for attempt := 1; attempt <= l.s.cfg.MaxReconnects; attempt++ {
		if attempt > 1 {
			select {
			case <-time.After(l.s.cfg.Backoff(attempt)):
			case <-ctx.Done():
				return ctx.Err()
			}
		}
		c, err := l.open(ctx)
		if err != nil {
			last = err
			continue
		}
		l.cur = c
		sent := 0
		var sendErr error
		for _, fr := range l.buf {
			if err := l.send(fr); err != nil {
				sendErr = err
				break
			}
			sent++
			l.s.count(func(s *Stats) { s.Resent++ })
			if l.maybeRotate(ctx) {
				break
			}
		}
		l.unsent = len(l.buf) - sent
		switch {
		case sendErr == nil:
			return nil
		case sent > 0:
			// 已有进展：按普通故障处理（先收下这条连接产出的 final 再重连）。
			return l.recover(ctx, sendErr)
		}
		last = sendErr
		c.failed = true
		go c.stream.Close(context.WithoutCancel(ctx))
	}
	l.cur = nil
	return fmt.Errorf("transcribe: reconnect failed after %d attempts: %w", l.s.cfg.MaxReconnects, last)
}

func (l *loop) emit(ev speech.TranscriptEvent) { l.s.out <- ev }

func (l *loop) finish(err error) {
	if err == nil {
		l.emit(speech.TranscriptEvent{Type: speech.TranscriptClosed})
	}
	l.s.mu.Lock()
	l.s.err = err
	l.s.mu.Unlock()
	close(l.quit)
	close(l.s.out)
	close(l.s.done)
}

// Input 把任意采样率、声道数的 PCM16 流转换为 16kHz 单声道的定长帧（含递增序号与偏移）。
type Input struct {
	channels int
	frameLen int
	odd      []byte
	rs       *audio.Resampler
	fr       *audio.Framer
}

// NewInput 创建输入转换器。frame 是帧时长，实时转写推荐 100ms。
func NewInput(sampleRate, channels int, frame time.Duration) (*Input, error) {
	if channels <= 0 {
		channels = 1
	}
	rs, err := audio.NewResampler(sampleRate, audio.TargetRate)
	if err != nil {
		return nil, err
	}
	fr, err := audio.NewFramer(audio.TargetRate, frame)
	if err != nil {
		return nil, err
	}
	return &Input{channels: channels, frameLen: channels * audio.BytesPerSample, rs: rs, fr: fr}, nil
}

// Write 写入一块交错 PCM16，返回凑满的帧。块大小任意。
func (in *Input) Write(pcm []byte) []speech.AudioFrame {
	if len(in.odd) > 0 {
		pcm = append(in.odd, pcm...)
		in.odd = nil
	}
	if r := len(pcm) % in.frameLen; r != 0 {
		in.odd = append([]byte(nil), pcm[len(pcm)-r:]...)
		pcm = pcm[:len(pcm)-r]
	}
	return frames(in.fr.Write(in.rs.Write(audio.ToMono(pcm, in.channels))))
}

// Flush 输出剩余音频（流结束时调用）。
func (in *Input) Flush() []speech.AudioFrame {
	out := frames(in.fr.Write(in.rs.Flush()))
	return append(out, frames(in.fr.Flush())...)
}

func frames(fs []audio.Frame) []speech.AudioFrame {
	out := make([]speech.AudioFrame, len(fs))
	for i, f := range fs {
		out[i] = speech.AudioFrame{Seq: f.Seq, Offset: f.Offset, PCM16: f.PCM16}
	}
	return out
}

// Resampler 是流式单声道 PCM16 重采样器（多相 Blackman-sinc 低通，分块写入与一次写入结果一致）。
// 厂商要求的采样率不是 16kHz 时，适配器用它在发送前转换。
type Resampler = audio.Resampler

// NewResampler 创建 from → to 的重采样器。
func NewResampler(from, to int) (*Resampler, error) { return audio.NewResampler(from, to) }
