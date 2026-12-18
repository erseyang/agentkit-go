// Package qwen 是阿里云百炼（DashScope）语音识别适配器：
//
//   - Realtime 实现 port.Transcriber：Paraformer 实时识别 WebSocket 协议
//     （run-task → 二进制音频 → finish-task），输出 partial / final；
//   - Batch 实现 port.BatchTranscriber：录音文件识别异步任务（提交 → 轮询 →
//     下载结果），可开启说话人分离。
//
// 实时流不提供说话人标签：会议场景按“会中实时字幕 + 会后批量转写 +
// speech.AlignSpeakers 回填说话人”组合使用。断线重连、帧去重与单连接时长续接由
// app/transcribe 会话层负责，本适配器只负责一条连接。
package qwen

import (
	"context"
	"crypto/rand"
	"encoding/json"
	"errors"
	"fmt"
	"iter"
	"net/http"
	"sync"
	"sync/atomic"
	"time"

	"github.com/coder/websocket"

	"go.qbxhub.com/agentkit-go/core/speech"
	"go.qbxhub.com/agentkit-go/port"
)

// 默认值。
const (
	DefaultRealtimeURL   = "wss://dashscope.aliyuncs.com/api-ws/v1/inference"
	DefaultRealtimeModel = "paraformer-realtime-v2"
)

// RealtimeConfig 是实时识别配置。
type RealtimeConfig struct {
	APIKey string
	// URL 默认 DefaultRealtimeURL；工作空间专属地址形如
	// wss://{WorkspaceId}.cn-beijing.maas.aliyuncs.com/api-ws/v1/inference。
	URL   string
	Model string
	// Workspace 可选：写入 X-DashScope-WorkSpace 头。
	Workspace string
	// VocabularyID 可选：热词表 ID（实时接口不支持内联热词）。
	VocabularyID string
	// Parameters 追加 / 覆盖 run-task 的 parameters（如 max_sentence_silence、
	// semantic_punctuation_enabled、disfluency_removal_enabled）。
	Parameters map[string]any
	// MaxSessionDuration 是单连接可持续的音频时长，交给会话层主动续接；0 表示不限。
	MaxSessionDuration time.Duration
	// StartTimeout 是等待 task-started 的上限，默认 10 秒。
	StartTimeout time.Duration
	// HTTPClient 可选：用于 WebSocket 握手（代理、超时）。
	HTTPClient *http.Client
}

// Realtime 实现 port.Transcriber。
type Realtime struct {
	cfg RealtimeConfig
}

var _ port.Transcriber = (*Realtime)(nil)

// NewRealtime 创建实时识别客户端。
func NewRealtime(cfg RealtimeConfig) (*Realtime, error) {
	if cfg.APIKey == "" {
		return nil, errors.New("qwen: APIKey is required")
	}
	if cfg.URL == "" {
		cfg.URL = DefaultRealtimeURL
	}
	if cfg.Model == "" {
		cfg.Model = DefaultRealtimeModel
	}
	if cfg.StartTimeout <= 0 {
		cfg.StartTimeout = 10 * time.Second
	}
	return &Realtime{cfg: cfg}, nil
}

// Capabilities 实现 port.Transcriber。
func (r *Realtime) Capabilities() speech.Capabilities {
	return speech.Capabilities{Streaming: true, SampleRate: 16000, MaxSessionDuration: r.cfg.MaxSessionDuration}
}

// APIError 是服务端返回的任务失败。
type APIError struct {
	Code    string
	Message string
}

func (e *APIError) Error() string { return fmt.Sprintf("qwen: %s: %s", e.Code, e.Message) }

type header struct {
	Action       string         `json:"action,omitempty"`
	Event        string         `json:"event,omitempty"`
	TaskID       string         `json:"task_id"`
	Streaming    string         `json:"streaming,omitempty"`
	ErrorCode    string         `json:"error_code,omitempty"`
	ErrorMessage string         `json:"error_message,omitempty"`
	Attributes   map[string]any `json:"attributes,omitempty"`
}

type clientMessage struct {
	Header  header         `json:"header"`
	Payload map[string]any `json:"payload"`
}

type word struct {
	BeginTime int64  `json:"begin_time"`
	EndTime   *int64 `json:"end_time"`
	Text      string `json:"text"`
}

type sentence struct {
	BeginTime   int64  `json:"begin_time"`
	EndTime     *int64 `json:"end_time"`
	Text        string `json:"text"`
	Heartbeat   bool   `json:"heartbeat"`
	SentenceEnd bool   `json:"sentence_end"`
	Words       []word `json:"words"`
}

type serverMessage struct {
	Header  header `json:"header"`
	Payload struct {
		Output struct {
			Sentence *sentence `json:"sentence"`
		} `json:"output"`
	} `json:"payload"`
}

// Open 实现 port.Transcriber：建立连接、发送 run-task 并等待 task-started。
func (r *Realtime) Open(ctx context.Context, cfg speech.TranscribeConfig) (port.TranscribeStream, error) {
	h := http.Header{}
	h.Set("Authorization", "Bearer "+r.cfg.APIKey)
	if r.cfg.Workspace != "" {
		h.Set("X-DashScope-WorkSpace", r.cfg.Workspace)
	}
	dctx, cancel := context.WithTimeout(ctx, r.cfg.StartTimeout)
	defer cancel()
	c, resp, err := websocket.Dial(dctx, r.cfg.URL, &websocket.DialOptions{HTTPHeader: h, HTTPClient: r.cfg.HTTPClient})
	if err != nil {
		if resp != nil {
			return nil, fmt.Errorf("qwen: dial: http %d: %w", resp.StatusCode, err)
		}
		return nil, fmt.Errorf("qwen: dial: %w", err)
	}
	c.SetReadLimit(1 << 20)

	rate := cfg.SampleRate
	if rate <= 0 {
		rate = 16000
	}
	params := map[string]any{"format": "pcm", "sample_rate": rate}
	if cfg.Language != "" {
		params["language_hints"] = []string{cfg.Language}
	}
	if r.cfg.VocabularyID != "" {
		params["vocabulary_id"] = r.cfg.VocabularyID
	}
	for k, v := range r.cfg.Parameters {
		params[k] = v
	}
	s := &stream{conn: c, taskID: newTaskID(), events: make(chan streamEvent, 256), done: make(chan struct{}), stop: make(chan struct{})}
	run := clientMessage{
		Header: header{Action: "run-task", TaskID: s.taskID, Streaming: "duplex"},
		Payload: map[string]any{
			"task_group": "audio", "task": "asr", "function": "recognition",
			"model": r.cfg.Model, "parameters": params, "input": map[string]any{},
		},
	}
	if err := s.writeJSON(dctx, run); err != nil {
		c.CloseNow()
		return nil, err
	}
	// 等待 task-started。
	for {
		msg, err := s.read(dctx)
		if err != nil {
			c.CloseNow()
			return nil, err
		}
		switch msg.Header.Event {
		case "task-started":
			go s.readLoop()
			return s, nil
		case "task-failed":
			c.CloseNow()
			return nil, &APIError{Code: msg.Header.ErrorCode, Message: msg.Header.ErrorMessage}
		}
	}
}

type streamEvent struct {
	ev  speech.TranscriptEvent
	err error
}

type stream struct {
	conn   *websocket.Conn
	taskID string
	acked  atomic.Uint64

	writeMu   sync.Mutex
	events    chan streamEvent
	done      chan struct{} // readLoop 退出
	stop      chan struct{} // Close 时通知 readLoop 不再等待消费者
	closeOnce sync.Once
	finishing atomic.Bool
	sentence  int
}

func (s *stream) writeJSON(ctx context.Context, v any) error {
	b, err := json.Marshal(v)
	if err != nil {
		return err
	}
	s.writeMu.Lock()
	defer s.writeMu.Unlock()
	if err := s.conn.Write(ctx, websocket.MessageText, b); err != nil {
		return fmt.Errorf("qwen: write: %w", err)
	}
	return nil
}

func (s *stream) read(ctx context.Context) (*serverMessage, error) {
	for {
		typ, b, err := s.conn.Read(ctx)
		if err != nil {
			return nil, fmt.Errorf("qwen: read: %w", err)
		}
		if typ != websocket.MessageText {
			continue
		}
		var msg serverMessage
		if err := json.Unmarshal(b, &msg); err != nil {
			return nil, fmt.Errorf("qwen: decode event: %w", err)
		}
		return &msg, nil
	}
}

// readLoop 把服务端事件转换为转写事件。
func (s *stream) readLoop() {
	defer close(s.done)
	defer close(s.events)
	for {
		msg, err := s.read(context.Background())
		if err != nil {
			if !s.finishing.Load() {
				s.emit(streamEvent{err: err})
			}
			return
		}
		switch msg.Header.Event {
		case "result-generated":
			if ev, ok := s.convert(msg.Payload.Output.Sentence); ok && !s.emit(streamEvent{ev: ev}) {
				return
			}
		case "task-finished":
			s.emit(streamEvent{ev: speech.TranscriptEvent{Type: speech.TranscriptClosed}})
			return
		case "task-failed":
			s.emit(streamEvent{err: &APIError{Code: msg.Header.ErrorCode, Message: msg.Header.ErrorMessage}})
			return
		}
	}
}

func (s *stream) emit(e streamEvent) bool {
	select {
	case s.events <- e:
		return true
	case <-s.stop:
		return false
	}
}

func (s *stream) convert(st *sentence) (speech.TranscriptEvent, bool) {
	if st == nil || st.Heartbeat {
		return speech.TranscriptEvent{}, false
	}
	end := st.BeginTime
	if st.EndTime != nil {
		end = *st.EndTime
	} else {
		// final 的 end_time 可能为 null：取最后一个词的结束时间。
		for _, w := range st.Words {
			if w.EndTime != nil && *w.EndTime > end {
				end = *w.EndTime
			}
		}
	}
	seg := speech.Segment{
		ID:    fmt.Sprintf("s%d", s.sentence),
		Start: time.Duration(st.BeginTime) * time.Millisecond,
		End:   time.Duration(end) * time.Millisecond,
		Text:  st.Text,
		Final: st.SentenceEnd,
	}
	typ := speech.TranscriptPartial
	if st.SentenceEnd {
		typ = speech.TranscriptFinal
		s.sentence++
	}
	return speech.TranscriptEvent{Type: typ, Segment: seg}, true
}

// Send 实现 port.TranscribeStream：以二进制帧发送 PCM16。
func (s *stream) Send(ctx context.Context, fr speech.AudioFrame) error {
	select {
	case <-s.done:
		return errors.New("qwen: stream closed")
	default:
	}
	s.writeMu.Lock()
	err := s.conn.Write(ctx, websocket.MessageBinary, fr.PCM16)
	s.writeMu.Unlock()
	if err != nil {
		return fmt.Errorf("qwen: send audio: %w", err)
	}
	s.acked.Store(fr.Seq)
	return nil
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

// LastAckedSeq 实现 port.TranscribeStream：协议没有逐帧确认，返回最后成功写出的帧。
func (s *stream) LastAckedSeq() uint64 { return s.acked.Load() }

// Close 实现 port.TranscribeStream：发送 finish-task，等待服务端输出剩余结果与
// task-finished 后关闭连接。ctx 结束时直接断开。
func (s *stream) Close(ctx context.Context) error {
	var err error
	s.closeOnce.Do(func() {
		select {
		case <-s.done:
		default:
			finish := clientMessage{Header: header{Action: "finish-task", TaskID: s.taskID, Streaming: "duplex"},
				Payload: map[string]any{"input": map[string]any{}}}
			if err = s.writeJSON(ctx, finish); err == nil {
				// 等待剩余结果与 task-finished；兜底超时防止服务端不回应时协程泄漏。
				timer := time.NewTimer(finishTimeout)
				defer timer.Stop()
				select {
				case <-s.done:
				case <-ctx.Done():
					err = ctx.Err()
				case <-timer.C:
					err = errors.New("qwen: timed out waiting for task-finished")
				}
			}
		}
		s.finishing.Store(true)
		close(s.stop)
		_ = s.conn.Close(websocket.StatusNormalClosure, "")
		<-s.done
	})
	return err
}

// finishTimeout 是 Close 等待 task-finished 的上限。
var finishTimeout = 30 * time.Second

func newTaskID() string {
	var b [16]byte
	_, _ = rand.Read(b[:])
	b[6] = b[6]&0x0f | 0x40
	b[8] = b[8]&0x3f | 0x80
	return fmt.Sprintf("%x-%x-%x-%x-%x", b[0:4], b[4:6], b[6:8], b[8:10], b[10:])
}
