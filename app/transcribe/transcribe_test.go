package transcribe_test

import (
	"context"
	"errors"
	"slices"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"go.qbxhub.com/agentkit-go/agenttest"
	"go.qbxhub.com/agentkit-go/app/transcribe"
	"go.qbxhub.com/agentkit-go/core/speech"
	"go.qbxhub.com/agentkit-go/port"
)

const frameDur = 100 * time.Millisecond

func frame(seq int) speech.AudioFrame {
	return speech.AudioFrame{Seq: uint64(seq), Offset: time.Duration(seq-1) * frameDur, PCM16: make([]byte, 3200)}
}

// run 打开会话，按 seqs 依次发送帧后关闭，返回全部事件与最终错误。
func run(t *testing.T, tr port.Transcriber, cfg transcribe.Config, seqs []int) ([]speech.TranscriptEvent, error, *transcribe.Session) {
	t.Helper()
	ctx := context.Background()
	cfg.Transcriber = tr
	cfg.Backoff = func(int) time.Duration { return time.Millisecond }
	s, err := transcribe.Open(ctx, cfg)
	if err != nil {
		t.Fatal(err)
	}
	var evs []speech.TranscriptEvent
	var last error
	var wg sync.WaitGroup
	wg.Add(1)
	go func() {
		defer wg.Done()
		for ev, err := range s.Events() {
			if err != nil {
				last = err
				return
			}
			evs = append(evs, ev)
		}
	}()
	for _, q := range seqs {
		if err := s.Send(ctx, frame(q)); err != nil {
			break
		}
	}
	_ = s.Close(ctx)
	wg.Wait()
	return evs, last, s
}

// checkTranscript 校验 final 不丢、不重、按序，且时间轴单调连续。
func checkTranscript(t *testing.T, evs []speech.TranscriptEvent, want []int) []speech.Segment {
	t.Helper()
	var finals []speech.Segment
	var got []int
	ids := map[string]bool{}
	for _, ev := range evs {
		if ev.Type != speech.TranscriptFinal {
			continue
		}
		seg := ev.Segment
		if ids[seg.ID] {
			t.Fatalf("duplicate final id %s", seg.ID)
		}
		ids[seg.ID] = true
		for _, w := range strings.Fields(seg.Text) {
			n, _ := strconv.Atoi(w)
			got = append(got, n)
		}
		if n := len(finals); n > 0 && seg.Start != finals[n-1].End {
			t.Fatalf("timeline not continuous: %s ends %s, next starts %s", finals[n-1].ID, finals[n-1].End, seg.Start)
		}
		if seg.End <= seg.Start {
			t.Fatalf("empty segment %+v", seg)
		}
		finals = append(finals, seg)
	}
	if !slices.Equal(got, want) {
		t.Fatalf("transcript frames\n got %v\nwant %v", got, want)
	}
	if len(finals) > 0 && finals[0].Start != time.Duration(want[0]-1)*frameDur {
		t.Fatalf("first segment starts at %s", finals[0].Start)
	}
	if evs[len(evs)-1].Type != speech.TranscriptClosed {
		t.Fatalf("last event = %s", evs[len(evs)-1].Type)
	}
	return finals
}

func seqRange(a, b int) []int {
	var out []int
	for i := a; i <= b; i++ {
		out = append(out, i)
	}
	return out
}

func TestDuplicateAndLateFramesDropped(t *testing.T) {
	var seqs []int
	for i := 1; i <= 23; i++ {
		seqs = append(seqs, i, i) // 弱网重发
		if i == 10 {
			seqs = append(seqs, 3) // 迟到的旧帧
		}
	}
	evs, err, s := run(t, &agenttest.FakeTranscriber{}, transcribe.Config{}, seqs)
	if err != nil {
		t.Fatal(err)
	}
	finals := checkTranscript(t, evs, seqRange(1, 23))
	if len(finals) != 5 || finals[4].Text != "21 22 23" { // 关闭时厂商输出剩余 final
		t.Fatalf("finals = %+v", finals)
	}
	if st := s.Stats(); st.Duplicates != 24 || st.Connections != 1 {
		t.Fatalf("stats = %+v", st)
	}
	if len(s.Transcript()) != 5 {
		t.Fatal("Transcript must return finals")
	}
}

func TestReconnectResendsUnfinishedAudio(t *testing.T) {
	fake := &agenttest.FakeTranscriber{DropAfter: map[int]int{0: 12}}
	evs, err, s := run(t, fake, transcribe.Config{}, seqRange(1, 25))
	if err != nil {
		t.Fatal(err)
	}
	checkTranscript(t, evs, seqRange(1, 25))
	// 第二条连接从最后一个 final（帧 10）之后开始重发。
	if got := fake.Streams()[1].Received(); got[0] != 11 {
		t.Fatalf("resend started at %d", got[0])
	}
	var retracted, reconnecting bool
	for _, ev := range evs {
		if ev.Type == speech.TranscriptPartial && ev.Segment.ID == "0:seg-2" && ev.Segment.Text == "" {
			retracted = true
		}
		reconnecting = reconnecting || ev.Type == speech.TranscriptReconnecting
	}
	if !retracted || !reconnecting {
		t.Fatalf("retracted=%v reconnecting=%v", retracted, reconnecting)
	}
	if st := s.Stats(); st.Reconnects != 1 || st.Resent < 3 || st.Connections != 2 {
		t.Fatalf("stats = %+v", st)
	}
}

func TestRotationBeforeSessionLimit(t *testing.T) {
	fake := &agenttest.FakeTranscriber{Caps: speech.Capabilities{MaxSessionDuration: 1200 * time.Millisecond}}
	evs, err, s := run(t, fake, transcribe.Config{}, seqRange(1, 40))
	if err != nil {
		t.Fatal(err)
	}
	checkTranscript(t, evs, seqRange(1, 40))
	st := s.Stats()
	if st.Reconnects != 0 || st.Rotations < 3 {
		t.Fatalf("expected proactive rotations without errors: %+v", st)
	}
	for _, ev := range evs {
		if ev.Type == speech.TranscriptReconnecting {
			t.Fatal("rotation must not look like a reconnect")
		}
	}
}

func TestSessionLimitWithoutRotationRecovers(t *testing.T) {
	fake := &agenttest.FakeTranscriber{Caps: speech.Capabilities{MaxSessionDuration: 1200 * time.Millisecond}}
	evs, err, s := run(t, fake, transcribe.Config{RotateAt: -1}, seqRange(1, 30))
	if err != nil {
		t.Fatal(err)
	}
	checkTranscript(t, evs, seqRange(1, 30))
	if st := s.Stats(); st.Reconnects == 0 || st.Rotations != 0 {
		t.Fatalf("stats = %+v", st)
	}
}

func TestGapFilledWithSilence(t *testing.T) {
	seqs := []int{1, 2, 3, 5, 6, 7, 8, 9, 10, 11}
	evs, err, _ := run(t, &agenttest.FakeTranscriber{}, transcribe.Config{}, seqs)
	if err != nil {
		t.Fatal(err)
	}
	finals := checkTranscript(t, evs, seqs)
	// 帧 4 丢失：静音补齐后，第一个分段（1 2 3 5 6）结束于帧 6 的结束时间 600ms。
	if finals[0].End != 600*time.Millisecond || finals[1].End != 1100*time.Millisecond {
		t.Fatalf("finals = %+v", finals)
	}
}

func TestDisconnectDuringClose(t *testing.T) {
	// 第二条连接在关闭前断开：会话应再连一次把剩余音频转写完。
	fake := &agenttest.FakeTranscriber{DropAfter: map[int]int{0: 7, 1: 4}}
	evs, err, _ := run(t, fake, transcribe.Config{}, seqRange(1, 12))
	if err != nil {
		t.Fatal(err)
	}
	checkTranscript(t, evs, seqRange(1, 12))
}

// flaky 只允许打开前 n 条连接。
type flaky struct {
	*agenttest.FakeTranscriber
	mu    sync.Mutex
	opens int
	n     int
}

func (f *flaky) Open(ctx context.Context, cfg speech.TranscribeConfig) (port.TranscribeStream, error) {
	f.mu.Lock()
	f.opens++
	ok := f.opens <= f.n
	f.mu.Unlock()
	if !ok {
		return nil, errors.New("service unavailable")
	}
	return f.FakeTranscriber.Open(ctx, cfg)
}

func TestReconnectGivesUp(t *testing.T) {
	tr := &flaky{FakeTranscriber: &agenttest.FakeTranscriber{DropAfter: map[int]int{0: 3}}, n: 1}
	evs, err, s := run(t, tr, transcribe.Config{MaxReconnects: 3}, seqRange(1, 10))
	if err == nil || !strings.Contains(err.Error(), "service unavailable") {
		t.Fatalf("err = %v", err)
	}
	if evs[len(evs)-1].Type == speech.TranscriptClosed {
		t.Fatal("failed session must not report a clean close")
	}
	if tr.opens != 4 {
		t.Fatalf("opens = %d", tr.opens)
	}
	if err := s.Send(context.Background(), frame(11)); err == nil {
		t.Fatal("Send after failure must error")
	}
}

func TestInputConvertsAndFrames(t *testing.T) {
	in, err := transcribe.NewInput(48000, 2, frameDur)
	if err != nil {
		t.Fatal(err)
	}
	stereo := make([]byte, 48000*2*2) // 1 秒
	var frames []speech.AudioFrame
	for i := 0; i < len(stereo); i += 999 { // 不规则块，含半帧
		frames = append(frames, in.Write(stereo[i:min(i+999, len(stereo))])...)
	}
	frames = append(frames, in.Flush()...)
	total := 0
	for i, f := range frames {
		if f.Seq != uint64(i+1) || f.Offset != time.Duration(i)*frameDur {
			t.Fatalf("frame %d: %+v", i, f.Seq)
		}
		total += len(f.PCM16)
	}
	if len(frames) != 10 || total != 32000 {
		t.Fatalf("frames=%d bytes=%d", len(frames), total)
	}
}
