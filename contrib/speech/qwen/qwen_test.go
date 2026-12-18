package qwen

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/coder/websocket"

	"go.qbxhub.com/agentkit-go/agenttest"
	"go.qbxhub.com/agentkit-go/app/transcribe"
	"go.qbxhub.com/agentkit-go/core/speech"
)

// fakeRealtime 模拟 Paraformer 实时协议：每收到 1600 字节（50ms）音频回一个 partial，
// 每 4 块回一个 final（end_time 为 null，只给词级时间），收到 finish-task 后回 task-finished。
type fakeRealtime struct {
	mu       sync.Mutex
	runTasks []map[string]any
	auth     string
	audio    int
	fail     string // 非空时 run-task 后回 task-failed
}

func (f *fakeRealtime) handler(t *testing.T) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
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
		send := func(v any) {
			b, _ := json.Marshal(v)
			_ = c.Write(ctx, websocket.MessageText, b)
		}
		var taskID string
		chunks, begin := 0, int64(0)
		for {
			typ, b, err := c.Read(ctx)
			if err != nil {
				return
			}
			if typ == websocket.MessageBinary {
				f.mu.Lock()
				f.audio += len(b)
				f.mu.Unlock()
				chunks++
				end := int64(chunks * 50)
				final := chunks%4 == 0
				sentence := map[string]any{"begin_time": begin, "text": fmt.Sprintf("句子%d", chunks/4), "sentence_end": final,
					"words": []map[string]any{{"begin_time": begin, "end_time": end, "text": "x"}}}
				if final {
					sentence["end_time"] = nil
				} else {
					sentence["end_time"] = end
				}
				send(map[string]any{"header": map[string]any{"event": "result-generated", "task_id": taskID},
					"payload": map[string]any{"output": map[string]any{"sentence": sentence}}})
				if final {
					begin = end
				}
				continue
			}
			var msg struct {
				Header  header         `json:"header"`
				Payload map[string]any `json:"payload"`
			}
			_ = json.Unmarshal(b, &msg)
			switch msg.Header.Action {
			case "run-task":
				taskID = msg.Header.TaskID
				f.mu.Lock()
				f.runTasks = append(f.runTasks, msg.Payload)
				fail := f.fail
				f.mu.Unlock()
				if fail != "" {
					send(map[string]any{"header": map[string]any{"event": "task-failed", "task_id": taskID,
						"error_code": fail, "error_message": "bad request"}})
					return
				}
				send(map[string]any{"header": map[string]any{"event": "task-started", "task_id": taskID}, "payload": map[string]any{}})
			case "finish-task":
				if msg.Header.TaskID != taskID {
					t.Errorf("finish-task id %s != %s", msg.Header.TaskID, taskID)
				}
				send(map[string]any{"header": map[string]any{"event": "task-finished", "task_id": taskID}, "payload": map[string]any{}})
				return
			}
		}
	}
}

func wsURL(s *httptest.Server) string { return "ws" + strings.TrimPrefix(s.URL, "http") }

func TestRealtimeProtocolThroughSession(t *testing.T) {
	fake := &fakeRealtime{}
	srv := httptest.NewServer(fake.handler(t))
	defer srv.Close()
	rt, err := NewRealtime(RealtimeConfig{APIKey: "sk-test", URL: wsURL(srv), Parameters: map[string]any{"max_sentence_silence": 800}})
	if err != nil {
		t.Fatal(err)
	}
	ctx := context.Background()
	sess, err := transcribe.Open(ctx, transcribe.Config{Transcriber: rt, Stream: speech.TranscribeConfig{Language: "zh"}})
	if err != nil {
		t.Fatal(err)
	}
	var finals []speech.Segment
	var partials int
	done := make(chan error)
	go func() {
		for ev, err := range sess.Events() {
			if err != nil {
				done <- err
				return
			}
			switch ev.Type {
			case speech.TranscriptFinal:
				finals = append(finals, ev.Segment)
			case speech.TranscriptPartial:
				partials++
			}
		}
		done <- nil
	}()
	for i := 1; i <= 10; i++ {
		fr := speech.AudioFrame{Seq: uint64(i), Offset: time.Duration(i-1) * 50 * time.Millisecond, PCM16: make([]byte, 1600)}
		if err := sess.Send(ctx, fr); err != nil {
			t.Fatal(err)
		}
	}
	if err := sess.Close(ctx); err != nil {
		t.Fatal(err)
	}
	if err := <-done; err != nil {
		t.Fatal(err)
	}
	if len(finals) != 2 || partials != 8 {
		t.Fatalf("finals=%+v partials=%d", finals, partials)
	}
	// end_time 为 null 时取词级结束时间；分段时间连续。
	if finals[0].Start != 0 || finals[0].End != 200*time.Millisecond || finals[1].Start != 200*time.Millisecond || finals[1].End != 400*time.Millisecond {
		t.Fatalf("finals = %+v", finals)
	}
	fake.mu.Lock()
	defer fake.mu.Unlock()
	params := fake.runTasks[0]["parameters"].(map[string]any)
	if fake.auth != "Bearer sk-test" || fake.runTasks[0]["model"] != DefaultRealtimeModel || params["format"] != "pcm" ||
		params["sample_rate"].(float64) != 16000 || params["max_sentence_silence"].(float64) != 800 ||
		fmt.Sprint(params["language_hints"]) != "[zh]" || fake.audio != 16000 {
		t.Fatalf("run-task = %+v auth=%q audio=%d", fake.runTasks[0], fake.auth, fake.audio)
	}
}

func TestRealtimeContract(t *testing.T) {
	fake := &fakeRealtime{}
	srv := httptest.NewServer(fake.handler(t))
	defer srv.Close()
	rt, _ := NewRealtime(RealtimeConfig{APIKey: "k", URL: wsURL(srv)})
	agenttest.TranscriberContract{Transcriber: rt, Frames: agenttest.SilentFrames(9, 50*time.Millisecond, 16000), WantFinals: 2}.Run(t)
}

func TestRealtimeTaskFailed(t *testing.T) {
	fake := &fakeRealtime{fail: "InvalidParameter"}
	srv := httptest.NewServer(fake.handler(t))
	defer srv.Close()
	rt, _ := NewRealtime(RealtimeConfig{APIKey: "k", URL: wsURL(srv)})
	_, err := rt.Open(context.Background(), speech.TranscribeConfig{})
	if e, ok := err.(*APIError); !ok || e.Code != "InvalidParameter" {
		t.Fatalf("err = %v", err)
	}
}

func TestRealtimeUnexpectedDisconnect(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		c, _ := websocket.Accept(w, r, nil)
		_, b, _ := c.Read(r.Context())
		var msg clientMessage
		_ = json.Unmarshal(b, &msg)
		out, _ := json.Marshal(map[string]any{"header": map[string]any{"event": "task-started", "task_id": msg.Header.TaskID}})
		_ = c.Write(r.Context(), websocket.MessageText, out)
		c.CloseNow() // 立即断开
	}))
	defer srv.Close()
	rt, _ := NewRealtime(RealtimeConfig{APIKey: "k", URL: wsURL(srv)})
	st, err := rt.Open(context.Background(), speech.TranscribeConfig{})
	if err != nil {
		t.Fatal(err)
	}
	var got error
	for _, err := range st.Events() {
		got = err
	}
	if got == nil {
		t.Fatal("disconnect must surface as an error event")
	}
	_ = st.Close(context.Background())
}

func TestBatchDiarization(t *testing.T) {
	var polls int
	var mu sync.Mutex
	var submitted map[string]any
	var srv *httptest.Server
	srv = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		mu.Lock()
		defer mu.Unlock()
		switch {
		case r.URL.Path == "/api/v1/services/audio/asr/transcription":
			if r.Header.Get("X-DashScope-Async") != "enable" || r.Header.Get("Authorization") != "Bearer sk" {
				http.Error(w, "missing headers", http.StatusBadRequest)
				return
			}
			_ = json.NewDecoder(r.Body).Decode(&submitted)
			_, _ = w.Write([]byte(`{"output":{"task_status":"PENDING","task_id":"t1"},"request_id":"r"}`))
		case r.URL.Path == "/api/v1/tasks/t1":
			if r.Method == http.MethodGet {
				http.Error(w, "use POST", http.StatusMethodNotAllowed) // 验证方法回退
				return
			}
			polls++
			if polls < 3 {
				_, _ = w.Write([]byte(`{"output":{"task_id":"t1","task_status":"RUNNING"}}`))
				return
			}
			fmt.Fprintf(w, `{"output":{"task_id":"t1","task_status":"SUCCEEDED","results":[{"file_url":"x","transcription_url":"%s/result.json","subtask_status":"SUCCEEDED"}]}}`, srv.URL)
		case r.URL.Path == "/result.json":
			if r.Header.Get("Authorization") != "" {
				http.Error(w, "result URL is pre-signed; do not send the key", http.StatusBadRequest)
				return
			}
			_, _ = w.Write([]byte(`{"transcripts":[{"channel_id":0,"text":"..","sentences":[
				{"begin_time":2100,"end_time":3000,"text":"好的","sentence_id":2,"speaker_id":1},
				{"begin_time":100,"end_time":2000,"text":"你好","sentence_id":1,"speaker_id":0}]}]}`))
		default:
			http.NotFound(w, r)
		}
	}))
	defer srv.Close()
	b, _ := NewBatch(BatchConfig{APIKey: "sk", BaseURL: srv.URL, PollInterval: time.Millisecond})
	segs, err := b.Transcribe(context.Background(), "https://oss.example.com/a.wav",
		speech.BatchOptions{Language: "zh", Diarization: true, SpeakerCountMin: 2, SpeakerCountMax: 3})
	if err != nil {
		t.Fatal(err)
	}
	if len(segs) != 2 || segs[0].Text != "你好" || segs[0].Speaker != "spk0" || segs[1].Speaker != "spk1" ||
		segs[0].Start != 100*time.Millisecond || segs[1].End != 3*time.Second {
		t.Fatalf("segs = %+v", segs)
	}
	params := submitted["parameters"].(map[string]any)
	if submitted["model"] != DefaultBatchModel || params["diarization_enabled"] != true || params["speaker_count"].(float64) != 3 {
		t.Fatalf("submitted = %+v", submitted)
	}
	// 与实时分段对齐说话人。
	aligned := speech.AlignSpeakers([]speech.Segment{{Start: 0, End: 1900 * time.Millisecond, Text: "你好", Final: true}}, segs)
	if aligned[0].Speaker != "spk0" {
		t.Fatalf("aligned = %+v", aligned)
	}
}

func TestBatchTaskFailed(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if strings.HasSuffix(r.URL.Path, "/transcription") {
			_, _ = w.Write([]byte(`{"output":{"task_status":"PENDING","task_id":"t1"}}`))
			return
		}
		_, _ = w.Write([]byte(`{"output":{"task_id":"t1","task_status":"SUCCEEDED","results":[{"subtask_status":"FAILED","code":"InvalidFile.DownloadFailed","message":"cannot download"}]}}`))
	}))
	defer srv.Close()
	b, _ := NewBatch(BatchConfig{APIKey: "sk", BaseURL: srv.URL})
	_, err := b.Transcribe(context.Background(), "https://x", speech.BatchOptions{})
	if e, ok := err.(*APIError); !ok || e.Code != "InvalidFile.DownloadFailed" {
		t.Fatalf("err = %v", err)
	}
}
