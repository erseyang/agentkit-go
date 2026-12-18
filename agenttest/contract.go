package agenttest

import (
	"context"
	"testing"
	"time"

	"go.qbxhub.com/agentkit-go/core/speech"
	"go.qbxhub.com/agentkit-go/port"
)

// TranscriberContract 是所有 port.Transcriber 实现都应通过的契约测试集。
// 各厂商适配器在单测（模拟服务端）与集成测试（真实服务）中复用同一套校验：
//
//   - 能力声明：Streaming 为 true，SampleRate > 0；
//   - 事件流：发送完音频并 Close 后，事件流正常结束（不以错误结尾）；
//   - final 分段：文本非空、Start <= End、按时间单调不重叠、ID 唯一；
//   - Close 幂等；Close 之后 Send 返回错误；
//   - LastAckedSeq 不超过已发送的最大帧序号。
//
// frames 是 16kHz（或 Capabilities().SampleRate）单声道 PCM16 帧；WantFinals 为最少的 final 数。
type TranscriberContract struct {
	Transcriber port.Transcriber
	Config      speech.TranscribeConfig
	Frames      []speech.AudioFrame
	WantFinals  int
	// Pace 是帧之间的发送间隔（真实服务通常需要接近实时的速度），默认不等待。
	Pace time.Duration
	// Timeout 是整个用例的上限，默认 2 分钟。
	Timeout time.Duration
}

// Run 执行契约测试，返回收到的 final 分段供调用方做额外断言。
func (c TranscriberContract) Run(t *testing.T) []speech.Segment {
	t.Helper()
	caps := c.Transcriber.Capabilities()
	if !caps.Streaming || caps.SampleRate <= 0 {
		t.Fatalf("contract: capabilities must declare streaming and a sample rate: %+v", caps)
	}
	timeout := c.Timeout
	if timeout <= 0 {
		timeout = 2 * time.Minute
	}
	ctx, cancel := context.WithTimeout(context.Background(), timeout)
	defer cancel()

	st, err := c.Transcriber.Open(ctx, c.Config)
	if err != nil {
		t.Fatalf("contract: open: %v", err)
	}
	type result struct {
		finals []speech.Segment
		err    error
	}
	done := make(chan result, 1)
	go func() {
		var r result
		for ev, err := range st.Events() {
			if err != nil {
				r.err = err
				break
			}
			if ev.Type == speech.TranscriptFinal {
				r.finals = append(r.finals, ev.Segment)
			}
		}
		done <- r
	}()

	var maxSeq uint64
	for _, fr := range c.Frames {
		if err := st.Send(ctx, fr); err != nil {
			t.Fatalf("contract: send frame %d: %v", fr.Seq, err)
		}
		maxSeq = max(maxSeq, fr.Seq)
		if c.Pace > 0 {
			time.Sleep(c.Pace)
		}
	}
	if acked := st.LastAckedSeq(); acked > maxSeq {
		t.Errorf("contract: LastAckedSeq %d exceeds the last sent seq %d", acked, maxSeq)
	}
	if err := st.Close(ctx); err != nil {
		t.Fatalf("contract: close: %v", err)
	}

	var r result
	select {
	case r = <-done:
	case <-ctx.Done():
		t.Fatal("contract: event stream did not end after Close")
	}
	if r.err != nil {
		t.Fatalf("contract: event stream ended with an error after a clean Close: %v", r.err)
	}
	if err := st.Close(ctx); err != nil {
		t.Errorf("contract: second Close must be a no-op: %v", err)
	}
	if err := st.Send(ctx, speech.AudioFrame{Seq: maxSeq + 1, PCM16: make([]byte, 320)}); err == nil {
		t.Error("contract: Send after Close must fail")
	}

	if len(r.finals) < c.WantFinals {
		t.Fatalf("contract: got %d final segments, want at least %d", len(r.finals), c.WantFinals)
	}
	ids := map[string]bool{}
	for i, s := range r.finals {
		if s.Text == "" {
			t.Errorf("contract: final %d has empty text", i)
		}
		if s.End < s.Start {
			t.Errorf("contract: final %d ends before it starts: %+v", i, s)
		}
		if i > 0 && s.Start < r.finals[i-1].End {
			t.Errorf("contract: final %d overlaps the previous one: %s < %s", i, s.Start, r.finals[i-1].End)
		}
		if s.ID != "" {
			if ids[s.ID] {
				t.Errorf("contract: duplicate final id %q", s.ID)
			}
			ids[s.ID] = true
		}
	}
	return r.finals
}

// SilentFrames 生成 n 帧（每帧 d）全零音频，序号从 1 开始。
func SilentFrames(n int, d time.Duration, rate int) []speech.AudioFrame {
	size := int(int64(rate)*int64(d)/int64(time.Second)) * 2
	out := make([]speech.AudioFrame, n)
	for i := range out {
		out[i] = speech.AudioFrame{Seq: uint64(i + 1), Offset: time.Duration(i) * d, PCM16: make([]byte, size)}
	}
	return out
}
