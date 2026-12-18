// Package openai 是 OpenAI 语音转写适配器：
//
//   - Realtime 实现 port.Transcriber：Realtime API 的转写会话（?intent=transcription），
//     默认模型 gpt-live-transcribe。该模型不支持服务端 VAD，final 只在客户端 commit 后产生，
//     适配器用本地能量检测在停顿处 commit（另有单轮最长时长兜底）；也可配置 ServerVAD
//     交给支持 VAD 的模型由服务端分句。不同轮次的完成事件可能乱序，适配器按 commit 顺序输出 final。
//   - Batch 实现 port.BatchTranscriber：/v1/audio/transcriptions 文件转写，默认
//     gpt-4o-transcribe-diarize + diarized_json（带时间与说话人）。
//
// 会话层（app/transcribe）按 16kHz 发送音频，Realtime 在内部重采样为 API 要求的 24kHz。
package openai

import (
	"context"
	"encoding/base64"
	"encoding/binary"
	"encoding/json"
	"errors"
	"fmt"
	"iter"
	"math"
	"net/http"
	"strings"
	"sync"
	"time"

	"github.com/coder/websocket"

	"go.qbxhub.com/agentkit-go/app/transcribe"
	"go.qbxhub.com/agentkit-go/core/speech"
	"go.qbxhub.com/agentkit-go/port"
)

// 默认值。
const (
	DefaultRealtimeURL   = "wss://api.openai.com/v1/realtime?intent=transcription"
	DefaultRealtimeModel = "gpt-live-transcribe"
	apiRate              = 24000
	inputRate            = 16000
)

// ServerVAD 是服务端语音活动检测配置（仅用于支持 VAD 的模型）。
type ServerVAD struct {
	Threshold         float64 `json:"threshold,omitempty"`
	PrefixPaddingMS   int     `json:"prefix_padding_ms,omitempty"`
	SilenceDurationMS int     `json:"silence_duration_ms,omitempty"`
}

// RealtimeConfig 是实时转写配置。
type RealtimeConfig struct {
	APIKey string
	URL    string // 默认 DefaultRealtimeURL
	Model  string // 默认 DefaultRealtimeModel
	// Prompt 描述录音内容，帮助识别；TranscribeConfig.Hotwords 作为 keywords 发送。
	Prompt string
	// Delay 可选：minimal / low / medium / high / xhigh（取决于模型是否支持）。
	Delay string
	// ServerVAD 非空时由服务端分句；为空时用本地停顿检测 commit。
	ServerVAD *ServerVAD
	// CommitSilence 是本地分句的停顿时长，默认 700ms；MaxTurn 是单轮最长音频，默认 15s。
	CommitSilence time.Duration
	MaxTurn       time.Duration
	// SilenceRMS 是判定静音的能量阈值（PCM16 RMS），默认 500。
	SilenceRMS float64
	// MaxSessionDuration 交给会话层主动续接；0 表示不限。
	MaxSessionDuration time.Duration
	// Header 是额外的握手头（如 OpenAI-Organization、OpenAI-Project）。
	Header       http.Header
	StartTimeout time.Duration // 等待 session.updated，默认 10s
	CloseTimeout time.Duration // Close 等待剩余结果，默认 30s
	HTTPClient   *http.Client
}

// Realtime 实现 port.Transcriber。
type Realtime struct {
	cfg RealtimeConfig
}

var _ port.Transcriber = (*Realtime)(nil)

// NewRealtime 创建实时转写客户端。
func NewRealtime(cfg RealtimeConfig) (*Realtime, error) {
	if cfg.APIKey == "" {
		return nil, errors.New("openai: APIKey is required")
	}
	if cfg.URL == "" {
		cfg.URL = DefaultRealtimeURL
	}
	if cfg.Model == "" {
		cfg.Model = DefaultRealtimeModel
	}
	if cfg.CommitSilence <= 0 {
		cfg.CommitSilence = 700 * time.Millisecond
	}
	if cfg.MaxTurn <= 0 {
		cfg.MaxTurn = 15 * time.Second
	}
	if cfg.SilenceRMS <= 0 {
		cfg.SilenceRMS = 500
	}
	if cfg.StartTimeout <= 0 {
		cfg.StartTimeout = 10 * time.Second
	}
	if cfg.CloseTimeout <= 0 {
		cfg.CloseTimeout = 30 * time.Second
	}
	return &Realtime{cfg: cfg}, nil
}

// Capabilities 实现 port.Transcriber。
func (r *Realtime) Capabilities() speech.Capabilities {
	return speech.Capabilities{Streaming: true, SampleRate: inputRate, MaxSessionDuration: r.cfg.MaxSessionDuration}
}

// APIError 是服务端 error 事件或失败的转写。
type APIError struct {
	Type    string `json:"type"`
	Code    string `json:"code"`
	Message string `json:"message"`
	Param   string `json:"param"`
}

func (e *APIError) Error() string {
	code := e.Code
	if code == "" {
		code = e.Type
	}
	return fmt.Sprintf("openai: %s: %s", code, e.Message)
}

type serverEvent struct {
	Type         string    `json:"type"`
	ItemID       string    `json:"item_id"`
	Delta        string    `json:"delta"`
	Transcript   string    `json:"transcript"`
	AudioStartMS *int64    `json:"audio_start_ms"`
	AudioEndMS   *int64    `json:"audio_end_ms"`
	Error        *APIError `json:"error"`
}

// sessionUpdate 构造 session.update 事件。
func (r *Realtime) sessionUpdate(cfg speech.TranscribeConfig) map[string]any {
	tr := map[string]any{"model": r.cfg.Model}
	if cfg.Language != "" {
		if legacyModel(r.cfg.Model) {
			tr["language"] = cfg.Language
		} else {
			tr["languages"] = []string{cfg.Language}
		}
	}
	if r.cfg.Prompt != "" {
		tr["prompt"] = r.cfg.Prompt
	}
	if kw := keywords(cfg.Hotwords); len(kw) > 0 {
		tr["keywords"] = kw
	}
	if r.cfg.Delay != "" {
		tr["delay"] = r.cfg.Delay
	}
	var td any // null：关闭服务端 VAD
	if v := r.cfg.ServerVAD; v != nil {
		m := map[string]any{"type": "server_vad"}
		b, _ := json.Marshal(v)
		_ = json.Unmarshal(b, &m)
		td = m
	}
	return map[string]any{"type": "session.update", "session": map[string]any{
		"type": "transcription",
		"audio": map[string]any{"input": map[string]any{
			"format":         map[string]any{"type": "audio/pcm", "rate": apiRate},
			"transcription":  tr,
			"turn_detection": td,
		}},
	}}
}

func legacyModel(m string) bool {
	return strings.HasPrefix(m, "whisper") || strings.HasPrefix(m, "gpt-4o")
}

// keywords 去掉 API 不接受的字符（<、>、换行）。
func keywords(in []string) []string {
	var out []string
	for _, k := range in {
		if k = strings.TrimSpace(k); k != "" && !strings.ContainsAny(k, "<>\r\n") {
			out = append(out, k)
		}
	}
	return out
}

// Open 实现 port.Transcriber：建立连接、配置转写会话并等待 session.updated。
func (r *Realtime) Open(ctx context.Context, cfg speech.TranscribeConfig) (port.TranscribeStream, error) {
	h := http.Header{}
	for k, v := range r.cfg.Header {
		h[k] = v
	}
	h.Set("Authorization", "Bearer "+r.cfg.APIKey)
	dctx, cancel := context.WithTimeout(ctx, r.cfg.StartTimeout)
	defer cancel()
	c, resp, err := websocket.Dial(dctx, r.cfg.URL, &websocket.DialOptions{HTTPHeader: h, HTTPClient: r.cfg.HTTPClient})
	if err != nil {
		if resp != nil {
			return nil, fmt.Errorf("openai: dial: http %d: %w", resp.StatusCode, err)
		}
		return nil, fmt.Errorf("openai: dial: %w", err)
	}
	c.SetReadLimit(4 << 20)
	rs, _ := transcribe.NewResampler(inputRate, apiRate)
	s := &stream{
		cfg: r.cfg, conn: c, rs: rs, items: map[string]*item{},
		events: make(chan streamEvent, 256), done: make(chan struct{}), stop: make(chan struct{}), settled: make(chan struct{}, 1),
	}
	if err := s.write(dctx, r.sessionUpdate(cfg)); err != nil {
		c.CloseNow()
		return nil, err
	}
	for {
		ev, err := s.read(dctx)
		if err != nil {
			c.CloseNow()
			return nil, err
		}
		switch ev.Type {
		case "session.updated":
			go s.readLoop()
			return s, nil
		case "error":
			c.CloseNow()
			return nil, ev.Error
		}
	}
}

type streamEvent struct {
	ev  speech.TranscriptEvent
	err error
}

type span struct{ start, end time.Duration }

type item struct {
	span    span
	hasSpan bool
	text    strings.Builder
	partial bool // 已输出过 partial
	done    bool
	final   string
}

type stream struct {
	cfg  RealtimeConfig
	conn *websocket.Conn
	rs   *transcribe.Resampler

	writeMu sync.Mutex

	mu        sync.Mutex
	appended  time.Duration // 本连接已发送的音频（按 16kHz 输入计）
	turnStart time.Duration // 未 commit 音频的起点
	speech    bool          // 本轮出现过语音
	silence   time.Duration // 最近一次语音之后的静音时长
	pending   []span        // 已 commit、尚未收到 committed 的音频区间
	order     []string      // 按 commit 顺序待输出的 item
	items     map[string]*item
	acked     uint64
	closing   bool
	closed    bool
	clean     bool // 正常关闭：readLoop 退出前输出 closed 事件

	events    chan streamEvent
	done      chan struct{}
	stop      chan struct{}
	settled   chan struct{}
	closeOnce sync.Once
}

func (s *stream) write(ctx context.Context, v any) error {
	b, err := json.Marshal(v)
	if err != nil {
		return err
	}
	s.writeMu.Lock()
	defer s.writeMu.Unlock()
	if err := s.conn.Write(ctx, websocket.MessageText, b); err != nil {
		return fmt.Errorf("openai: write: %w", err)
	}
	return nil
}

func (s *stream) read(ctx context.Context) (*serverEvent, error) {
	for {
		typ, b, err := s.conn.Read(ctx)
		if err != nil {
			return nil, fmt.Errorf("openai: read: %w", err)
		}
		if typ != websocket.MessageText {
			continue
		}
		var ev serverEvent
		if err := json.Unmarshal(b, &ev); err != nil {
			return nil, fmt.Errorf("openai: decode event: %w", err)
		}
		return &ev, nil
	}
}

// Send 实现 port.TranscribeStream：重采样为 24kHz 后追加到输入缓冲，并在停顿处 commit。
func (s *stream) Send(ctx context.Context, fr speech.AudioFrame) error {
	s.mu.Lock()
	if s.closing || s.closed {
		s.mu.Unlock()
		return errors.New("openai: stream closed")
	}
	s.mu.Unlock()
	select {
	case <-s.done:
		return errors.New("openai: stream closed")
	default:
	}
	if err := s.appendAudio(ctx, s.rs.Write(fr.PCM16)); err != nil {
		return err
	}
	d := time.Duration(len(fr.PCM16)/2) * time.Second / inputRate
	s.mu.Lock()
	s.acked = fr.Seq
	s.appended += d
	commit := false
	if rms(fr.PCM16) >= s.cfg.SilenceRMS {
		s.speech, s.silence = true, 0
	} else {
		s.silence += d
	}
	if s.cfg.ServerVAD == nil {
		turn := s.appended - s.turnStart
		switch {
		case s.speech && s.silence >= s.cfg.CommitSilence:
			commit = true
		case turn >= s.cfg.MaxTurn && s.speech:
			commit = true
		case turn >= s.cfg.MaxTurn:
			// 整轮都是静音：清空缓冲，不产生空转写。
			s.turnStart = s.appended
			s.mu.Unlock()
			return s.write(ctx, map[string]any{"type": "input_audio_buffer.clear"})
		}
	}
	s.mu.Unlock()
	if commit {
		return s.commit(ctx)
	}
	return nil
}

func (s *stream) appendAudio(ctx context.Context, pcm []byte) error {
	if len(pcm) == 0 {
		return nil
	}
	return s.write(ctx, map[string]any{"type": "input_audio_buffer.append", "audio": base64.StdEncoding.EncodeToString(pcm)})
}

// commit 提交本轮音频并记录其时间区间（等待 committed 事件对应到 item）。
func (s *stream) commit(ctx context.Context) error {
	s.mu.Lock()
	if s.appended <= s.turnStart {
		s.mu.Unlock()
		return nil
	}
	s.pending = append(s.pending, span{s.turnStart, s.appended})
	s.turnStart, s.speech, s.silence = s.appended, false, 0
	s.mu.Unlock()
	return s.write(ctx, map[string]any{"type": "input_audio_buffer.commit"})
}

func rms(pcm []byte) float64 {
	n := len(pcm) / 2
	if n == 0 {
		return 0
	}
	var sum float64
	for i := 0; i+1 < len(pcm); i += 2 {
		v := float64(int16(binary.LittleEndian.Uint16(pcm[i:])))
		sum += v * v
	}
	return math.Sqrt(sum / float64(n))
}

func (s *stream) emit(e streamEvent) bool {
	select {
	case s.events <- e:
		return true
	case <-s.stop:
		return false
	}
}

func (s *stream) readLoop() {
	defer close(s.done)
	defer close(s.events)
	for {
		ev, err := s.read(context.Background())
		if err != nil {
			s.mu.Lock()
			quiet, clean := s.closing, s.clean
			s.mu.Unlock()
			switch {
			case clean:
				s.emit(streamEvent{ev: speech.TranscriptEvent{Type: speech.TranscriptClosed}})
			case !quiet:
				s.emit(streamEvent{err: err})
			}
			return
		}
		out, err := s.handle(ev)
		for _, e := range out {
			if !s.emit(streamEvent{ev: e}) {
				return
			}
		}
		if err != nil {
			s.emit(streamEvent{err: err})
			return
		}
	}
}

// handle 处理一个服务端事件，返回要输出的转写事件。
func (s *stream) handle(ev *serverEvent) ([]speech.TranscriptEvent, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	get := func(id string) *item {
		it, ok := s.items[id]
		if !ok {
			it = &item{}
			s.items[id] = it
		}
		return it
	}
	var out []speech.TranscriptEvent
	switch ev.Type {
	case "input_audio_buffer.speech_started":
		it := get(ev.ItemID)
		if ev.AudioStartMS != nil {
			it.span.start, it.hasSpan = time.Duration(*ev.AudioStartMS)*time.Millisecond, true
			it.span.end = it.span.start
		}
	case "input_audio_buffer.speech_stopped":
		it := get(ev.ItemID)
		if ev.AudioEndMS != nil {
			it.span.end = time.Duration(*ev.AudioEndMS) * time.Millisecond
		}
	case "input_audio_buffer.committed":
		it := get(ev.ItemID)
		switch {
		case it.hasSpan:
			// 服务端 VAD 自动提交：时间来自 speech_started / stopped。
			s.speech = false
		case len(s.pending) > 0: // 本地 commit：按顺序对应区间
			it.span, it.hasSpan = s.pending[0], true
			s.pending = s.pending[1:]
		}
		s.order = append(s.order, ev.ItemID)
	case "conversation.item.input_audio_transcription.delta":
		it := get(ev.ItemID)
		it.text.WriteString(ev.Delta)
		it.partial = true
		out = append(out, speech.TranscriptEvent{Type: speech.TranscriptPartial, Segment: s.segment(ev.ItemID, it, it.text.String(), false)})
	case "conversation.item.input_audio_transcription.completed":
		it := get(ev.ItemID)
		it.done, it.final = true, strings.TrimSpace(ev.Transcript)
	case "conversation.item.input_audio_transcription.failed":
		get(ev.ItemID).done = true // 跳过这一轮，不阻塞后续 final
	case "error":
		if ev.Error != nil && ev.Error.Code == "input_audio_buffer_commit_empty" {
			if len(s.pending) > 0 {
				s.pending = s.pending[1:]
			}
			break
		}
		if ev.Error == nil {
			ev.Error = &APIError{Message: "unknown error"}
		}
		return out, ev.Error
	}
	// 按 commit 顺序输出已完成的 final。
	for len(s.order) > 0 {
		id := s.order[0]
		it := s.items[id]
		if !it.done {
			break
		}
		s.order = s.order[1:]
		delete(s.items, id)
		switch {
		case it.final != "":
			out = append(out, speech.TranscriptEvent{Type: speech.TranscriptFinal, Segment: s.segment(id, it, it.final, true)})
		case it.partial: // 空结果：撤回 partial
			out = append(out, speech.TranscriptEvent{Type: speech.TranscriptPartial, Segment: s.segment(id, it, "", false)})
		}
	}
	if s.closing && len(s.order) == 0 && len(s.pending) == 0 {
		select {
		case s.settled <- struct{}{}:
		default:
		}
	}
	return out, nil
}

func (s *stream) segment(id string, it *item, text string, final bool) speech.Segment {
	sp := it.span
	if !it.hasSpan { // 尚未 commit：取当前未提交的音频区间
		sp = span{s.turnStart, s.appended}
	}
	return speech.Segment{ID: id, Start: sp.start, End: max(sp.end, sp.start), Text: text, Final: final}
}

// Events 实现 port.TranscribeStream。
func (s *stream) Events() iter.Seq2[speech.TranscriptEvent, error] {
	return func(yield func(speech.TranscriptEvent, error) bool) {
		for e := range s.events {
			if !yield(e.ev, e.err) {
				return
			}
		}
	}
}

// LastAckedSeq 实现 port.TranscribeStream：协议没有逐帧确认，返回最后发送的帧。
func (s *stream) LastAckedSeq() uint64 {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.acked
}

// Close 实现 port.TranscribeStream：提交剩余音频，等待全部 final（或超时）后关闭连接。
func (s *stream) Close(ctx context.Context) error {
	var err error
	s.closeOnce.Do(func() {
		select {
		case <-s.done:
		default:
			// 送出重采样器尾部，再提交剩余音频。
			if err = s.appendAudio(ctx, s.rs.Flush()); err == nil {
				s.mu.Lock()
				s.closing = true
				hasAudio := s.appended > s.turnStart && s.speech
				s.mu.Unlock()
				if hasAudio {
					err = s.commit(ctx)
				}
			}
			s.mu.Lock()
			s.closing = true
			idle := len(s.order) == 0 && len(s.pending) == 0
			s.mu.Unlock()
			if err == nil && !idle {
				timer := time.NewTimer(s.cfg.CloseTimeout)
				defer timer.Stop()
				select {
				case <-s.settled:
				case <-s.done:
				case <-ctx.Done():
					err = ctx.Err()
				case <-timer.C:
					err = errors.New("openai: timed out waiting for final transcripts")
				}
			}
			s.mu.Lock()
			s.clean = err == nil
			s.mu.Unlock()
		}
		s.mu.Lock()
		s.closing, s.closed = true, true
		s.mu.Unlock()
		_ = s.conn.Close(websocket.StatusNormalClosure, "")
		// 给 readLoop 输出剩余事件的机会；消费者不再读取时不无限等待。
		select {
		case <-s.done:
		case <-time.After(5 * time.Second):
		}
		close(s.stop)
		<-s.done
	})
	return err
}
