package openai

import (
	"context"
	"encoding/base64"
	"encoding/binary"
	"encoding/json"
	"fmt"
	"io"
	"math"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/coder/websocket"

	"go.qbxhub.com/agentkit-go/agenttest"
	"go.qbxhub.com/agentkit-go/app/transcribe"
	"go.qbxhub.com/agentkit-go/core/speech"
)

// fakeRealtime 模拟 Realtime 转写会话。手动 commit 模式下：每次 commit 回 committed，
// 并对上一轮“压着不完成”，等下一轮 commit 后先完成新一轮、再完成旧一轮（模拟乱序）。
type fakeRealtime struct {
	mu      sync.Mutex
	update  map[string]any
	auth    string
	audio   int // 收到的 24kHz 音频字节
	commits int
	clears  int
	vad     bool // 服务端 VAD 模式：收到第一段音频后按毫秒时间回 speech_started/stopped
}

func (f *fakeRealtime) handler(t *testing.T) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Query().Get("intent") != "transcription" {
			http.Error(w, "intent required", http.StatusBadRequest)
			return
		}
		f.mu.Lock()
		f.auth = r.Header.Get("Authorization")
		f.mu.Unlock()
		c, err := websocket.Accept(w, r, nil)
		if err != nil {
			t.Error(err)
			return
		}
		defer c.CloseNow()
		ctx := r.Context()
		send := func(v map[string]any) {
			b, _ := json.Marshal(v)
			_ = c.Write(ctx, websocket.MessageText, b)
		}
		complete := func(id, text string) {
			if text != "" {
				send(map[string]any{"type": "conversation.item.input_audio_transcription.delta", "item_id": id, "delta": text[:len(text)/2]})
			}
			send(map[string]any{"type": "conversation.item.input_audio_transcription.completed", "item_id": id, "transcript": text})
		}
		held := ""
		vadSent := false
		for {
			_, b, err := c.Read(ctx)
			if err != nil {
				return
			}
			var ev map[string]any
			_ = json.Unmarshal(b, &ev)
			switch ev["type"] {
			case "session.update":
				f.mu.Lock()
				f.update = ev
				f.mu.Unlock()
				send(map[string]any{"type": "session.created"})
				send(map[string]any{"type": "session.updated"})
			case "input_audio_buffer.append":
				pcm, _ := base64.StdEncoding.DecodeString(ev["audio"].(string))
				f.mu.Lock()
				f.audio += len(pcm)
				vad := f.vad
				f.mu.Unlock()
				if vad && !vadSent {
					vadSent = true
					send(map[string]any{"type": "input_audio_buffer.speech_started", "item_id": "v1", "audio_start_ms": 120})
					send(map[string]any{"type": "input_audio_buffer.speech_stopped", "item_id": "v1", "audio_end_ms": 900})
					send(map[string]any{"type": "input_audio_buffer.committed", "item_id": "v1"})
					complete("v1", "服务端分句")
				}
			case "input_audio_buffer.clear":
				f.mu.Lock()
				f.clears++
				f.mu.Unlock()
			case "input_audio_buffer.commit":
				f.mu.Lock()
				f.commits++
				n := f.commits
				f.mu.Unlock()
				id := fmt.Sprintf("item_%d", n)
				send(map[string]any{"type": "input_audio_buffer.committed", "item_id": id})
				text := fmt.Sprintf("第%d句话", n)
				vad := f.vad
				switch {
				case vad:
					complete(id, "") // 服务端 VAD 模式下 Close 提交的尾音没有内容
				case n == 1:
					held = id // 第一轮先不完成
				case held != "":
					complete(id, text) // 新一轮先完成……
					complete(held, "第1句话")
					held = ""
				default:
					complete(id, text)
				}
			}
		}
	}
}

func wsURL(s *httptest.Server) string {
	return "ws" + strings.TrimPrefix(s.URL, "http") + "/v1/realtime?intent=transcription"
}

func tone(n int) []byte { // n 个 16kHz 采样的正弦（RMS ≈ 5600）
	out := make([]byte, 0, n*2)
	for i := range n {
		out = binary.LittleEndian.AppendUint16(out, uint16(int16(8000*math.Sin(float64(i)/5))))
	}
	return out
}

// speechFrames 生成“语音 / 静音”交替的 100ms 帧。
func speechFrames(pattern ...int) []speech.AudioFrame {
	var out []speech.AudioFrame
	seq := 0
	for i, n := range pattern {
		for range n {
			pcm := make([]byte, 3200)
			if i%2 == 0 {
				pcm = tone(1600)
			}
			out = append(out, speech.AudioFrame{Seq: uint64(seq + 1), Offset: time.Duration(seq) * 100 * time.Millisecond, PCM16: pcm})
			seq++
		}
	}
	return out
}

func TestRealtimeContractAndOrdering(t *testing.T) {
	fake := &fakeRealtime{}
	srv := httptest.NewServer(fake.handler(t))
	defer srv.Close()
	rt, err := NewRealtime(RealtimeConfig{APIKey: "sk-test", URL: wsURL(srv), Prompt: "客服通话"})
	if err != nil {
		t.Fatal(err)
	}
	finals := agenttest.TranscriberContract{
		Transcriber: rt,
		Config:      speech.TranscribeConfig{Language: "zh", Hotwords: []string{"退款", "bad<kw>", " "}},
		// 语音 5 帧、静音 8 帧（≥700ms 触发 commit）、语音 5 帧、静音 8 帧、语音 3 帧（Close 时提交）
		Frames:     speechFrames(5, 8, 5, 8, 3),
		WantFinals: 3,
	}.Run(t)
	// 服务端乱序完成，适配器仍按 commit 顺序输出。
	if finals[0].Text != "第1句话" || finals[1].Text != "第2句话" || finals[2].Text != "第3句话" {
		t.Fatalf("finals out of order: %+v", finals)
	}
	if finals[0].Start != 0 || finals[0].End != 1200*time.Millisecond || finals[1].Start != 1200*time.Millisecond || finals[2].End != 2900*time.Millisecond {
		t.Fatalf("spans = %+v", finals)
	}
	fake.mu.Lock()
	defer fake.mu.Unlock()
	sess := fake.update["session"].(map[string]any)
	in := sess["audio"].(map[string]any)["input"].(map[string]any)
	tr := in["transcription"].(map[string]any)
	if sess["type"] != "transcription" || in["format"].(map[string]any)["rate"].(float64) != 24000 || in["turn_detection"] != nil ||
		tr["model"] != DefaultRealtimeModel || fmt.Sprint(tr["languages"]) != "[zh]" || fmt.Sprint(tr["keywords"]) != "[退款]" ||
		tr["prompt"] != "客服通话" || fake.auth != "Bearer sk-test" {
		t.Fatalf("session.update = %+v auth=%q", fake.update, fake.auth)
	}
	// 29 帧 × 3200 字节 16kHz → 24kHz 约 1.5 倍。
	if want := 29 * 3200 * 3 / 2; math.Abs(float64(fake.audio-want)) > 64 {
		t.Fatalf("upsampled audio = %d bytes, want ~%d", fake.audio, want)
	}
}

func TestRealtimeSilenceCleared(t *testing.T) {
	fake := &fakeRealtime{}
	srv := httptest.NewServer(fake.handler(t))
	defer srv.Close()
	rt, _ := NewRealtime(RealtimeConfig{APIKey: "k", URL: wsURL(srv), MaxTurn: time.Second})
	agenttest.TranscriberContract{Transcriber: rt, Frames: speechFrames(0, 25)}.Run(t) // 只有静音
	fake.mu.Lock()
	defer fake.mu.Unlock()
	if fake.commits != 0 || fake.clears != 2 {
		t.Fatalf("silence must be cleared, not committed: commits=%d clears=%d", fake.commits, fake.clears)
	}
}

func TestRealtimeServerVAD(t *testing.T) {
	fake := &fakeRealtime{vad: true}
	srv := httptest.NewServer(fake.handler(t))
	defer srv.Close()
	rt, _ := NewRealtime(RealtimeConfig{APIKey: "k", URL: wsURL(srv), Model: "gpt-4o-transcribe", ServerVAD: &ServerVAD{SilenceDurationMS: 400}})
	finals := agenttest.TranscriberContract{Transcriber: rt, Config: speech.TranscribeConfig{Language: "en"}, Frames: speechFrames(10), WantFinals: 1}.Run(t)
	if finals[0].Text != "服务端分句" || finals[0].Start != 120*time.Millisecond || finals[0].End != 900*time.Millisecond {
		t.Fatalf("finals = %+v", finals)
	}
	fake.mu.Lock()
	defer fake.mu.Unlock()
	in := fake.update["session"].(map[string]any)["audio"].(map[string]any)["input"].(map[string]any)
	td := in["turn_detection"].(map[string]any)
	if td["type"] != "server_vad" || td["silence_duration_ms"].(float64) != 400 || in["transcription"].(map[string]any)["language"] != "en" {
		t.Fatalf("session = %+v", in)
	}
}

func TestRealtimeErrorEvent(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		c, _ := websocket.Accept(w, r, nil)
		defer c.CloseNow()
		_, _, _ = c.Read(r.Context())
		b, _ := json.Marshal(map[string]any{"type": "error", "error": map[string]any{"type": "invalid_request_error", "code": "invalid_value", "message": "bad model"}})
		_ = c.Write(r.Context(), websocket.MessageText, b)
		_, _, _ = c.Read(r.Context())
	}))
	defer srv.Close()
	rt, _ := NewRealtime(RealtimeConfig{APIKey: "k", URL: wsURL(srv)})
	_, err := rt.Open(context.Background(), speech.TranscribeConfig{})
	if e, ok := err.(*APIError); !ok || e.Code != "invalid_value" {
		t.Fatalf("err = %v", err)
	}
}

func TestRealtimeThroughSession(t *testing.T) {
	fake := &fakeRealtime{}
	srv := httptest.NewServer(fake.handler(t))
	defer srv.Close()
	rt, _ := NewRealtime(RealtimeConfig{APIKey: "k", URL: wsURL(srv)})
	ctx := context.Background()
	sess, err := transcribe.Open(ctx, transcribe.Config{Transcriber: rt})
	if err != nil {
		t.Fatal(err)
	}
	go func() {
		for range sess.Events() {
		}
	}()
	for _, fr := range speechFrames(5, 8, 5, 8) {
		if err := sess.Send(ctx, fr); err != nil {
			t.Fatal(err)
		}
	}
	if err := sess.Close(ctx); err != nil {
		t.Fatal(err)
	}
	if tr := sess.Transcript(); len(tr) != 2 || tr[0].Text != "第1句话" || tr[1].Start != tr[0].End {
		t.Fatalf("transcript = %+v", tr)
	}
}

func TestBatchDiarizedUpload(t *testing.T) {
	var got struct {
		fields map[string][]string
		file   []byte
		name   string
		auth   string
	}
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/audio/meeting.mp3":
			_, _ = w.Write([]byte("fake-mp3-bytes"))
		case "/v1/audio/transcriptions":
			got.auth = r.Header.Get("Authorization")
			if err := r.ParseMultipartForm(1 << 20); err != nil {
				http.Error(w, err.Error(), 400)
				return
			}
			got.fields = r.MultipartForm.Value
			f, h, _ := r.FormFile("file")
			got.file, _ = io.ReadAll(f)
			got.name = h.Filename
			_, _ = w.Write([]byte(`{"task":"transcribe","duration":11.8,"text":"..","segments":[
				{"type":"transcript.text.segment","id":"seg_001","start":0.0,"end":4.7,"text":" 您好，这里是客服。","speaker":"agent"},
				{"type":"transcript.text.segment","id":"seg_002","start":4.7,"end":11.8,"text":"我要退款。","speaker":"A"}]}`))
		default:
			http.NotFound(w, r)
		}
	}))
	defer srv.Close()
	b, _ := NewBatch(BatchConfig{APIKey: "sk", BaseURL: srv.URL + "/v1", KnownSpeakerNames: []string{"agent"},
		KnownSpeakerReferences: []string{"data:audio/wav;base64,AAAA"}})
	segs, err := b.Transcribe(context.Background(), srv.URL+"/audio/meeting.mp3", speech.BatchOptions{Language: "zh", Diarization: true})
	if err != nil {
		t.Fatal(err)
	}
	if len(segs) != 2 || segs[0].Speaker != "agent" || segs[0].Text != "您好，这里是客服。" || segs[1].Start != 4700*time.Millisecond || segs[1].End != 11800*time.Millisecond {
		t.Fatalf("segs = %+v", segs)
	}
	f := got.fields
	if got.auth != "Bearer sk" || got.name != "meeting.mp3" || string(got.file) != "fake-mp3-bytes" ||
		f["model"][0] != DefaultBatchModel || f["response_format"][0] != "diarized_json" || f["chunking_strategy"][0] != "auto" ||
		f["language"][0] != "zh" || f["known_speaker_names[]"][0] != "agent" || len(f["known_speaker_references[]"]) != 1 {
		t.Fatalf("request = %+v name=%s", f, got.name)
	}

	// 本地文件与错误响应。
	path := filepath.Join(t.TempDir(), "a.wav")
	_ = os.WriteFile(path, []byte("wav"), 0o644)
	bad := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusBadRequest)
		_, _ = w.Write([]byte(`{"error":{"type":"invalid_request_error","code":"unsupported_format","message":"bad file"}}`))
	}))
	defer bad.Close()
	b2, _ := NewBatch(BatchConfig{APIKey: "sk", BaseURL: bad.URL})
	if _, err := b2.Transcribe(context.Background(), "file://"+path, speech.BatchOptions{}); err == nil || !strings.Contains(err.Error(), "unsupported_format") {
		t.Fatalf("err = %v", err)
	}
}
