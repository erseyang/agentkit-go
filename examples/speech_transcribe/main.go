// speech_transcribe 演示会议转写全流程：实时字幕 → 会后说话人分离 → 对齐 → 结构化纪要。
//
// 要点：
//   - transcribe.NewInput 把任意采样率 / 声道的 PCM16（这里是 44.1kHz 立体声）转为 16kHz 单声道帧；
//   - transcribe.Open 在厂商长连接之上提供“不丢、不重、时间轴连续”的转写流：
//     演示中第一条连接中途断开，会话自动重连并从最后一个 final 之后续传；
//   - 会后用录音文件转写拿到说话人标签，speech.AlignSpeakers 按时间重叠回填到实时字幕；
//   - 最后用 agentkit.Generate[T] 输出结构化会议纪要。
//
// 实际接入时把 demoASR / demoBatch 换成 contrib/speech/qwen 的 Realtime / Batch。
//
// 运行：go run ./examples/speech_transcribe
package main

import (
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"iter"
	"log"
	"math"
	"strings"
	"sync"
	"time"

	agentkit "go.qbxhub.com/agentkit-go"
	"go.qbxhub.com/agentkit-go/agenttest"
	"go.qbxhub.com/agentkit-go/app/transcribe"
	"go.qbxhub.com/agentkit-go/core/speech"
	"go.qbxhub.com/agentkit-go/examples/internal/exampleutil"
	"go.qbxhub.com/agentkit-go/port"
)

// 会议台词：每句覆盖的帧（100ms 一帧）与说话人。
var script = []struct {
	from, to uint64
	speaker  string
	text     string
}{
	{1, 20, "spk0", "大家好，今天同步一下十二月的退款数据。"},
	{21, 45, "spk1", "十二月退款率百分之三点二，比上月下降零点五个百分点。"},
	{46, 60, "spk0", "好的，下周把高风险商家名单发给风控。"},
}

type MeetingSummary struct {
	Topic       string   `json:"topic" desc:"会议主题"`
	KeyFigures  []string `json:"key_figures" desc:"关键数据，原样保留数字"`
	ActionItems []struct {
		Owner string `json:"owner" desc:"负责人（说话人标签）"`
		Task  string `json:"task"`
	} `json:"action_items"`
}

func main() {
	ctx := context.Background()

	exampleutil.Title("实时字幕（第一条连接会在第 3 秒断开）")
	sess, err := transcribe.Open(ctx, transcribe.Config{Transcriber: &demoASR{}})
	if err != nil {
		log.Fatal(err)
	}
	var realtime []speech.Segment
	var wg sync.WaitGroup
	wg.Add(1)
	go func() {
		defer wg.Done()
		for ev, err := range sess.Events() {
			if err != nil {
				log.Fatal(err)
			}
			switch ev.Type {
			case speech.TranscriptFinal:
				fmt.Printf("  ✓ [%5.1fs - %5.1fs] %s\n", ev.Segment.Start.Seconds(), ev.Segment.End.Seconds(), ev.Segment.Text)
				realtime = append(realtime, ev.Segment)
			case speech.TranscriptReconnecting:
				fmt.Printf("  ↻ 连接中断，正在重连续传：%s\n", ev.Segment.Text)
			}
		}
	}()

	// 模拟麦克风：44.1kHz 立体声，每 200ms 一块。
	in, err := transcribe.NewInput(44100, 2, 100*time.Millisecond)
	if err != nil {
		log.Fatal(err)
	}
	mic := synthesize(44100, 2, 6*time.Second)
	chunk := 44100 * 2 * 2 / 5
	for i := 0; i < len(mic); i += chunk {
		for _, fr := range in.Write(mic[i:min(i+chunk, len(mic))]) {
			if err := sess.Send(ctx, fr); err != nil {
				log.Fatal(err)
			}
		}
	}
	for _, fr := range in.Flush() {
		_ = sess.Send(ctx, fr)
	}
	if err := sess.Close(ctx); err != nil {
		log.Fatal(err)
	}
	wg.Wait()
	st := sess.Stats()
	fmt.Printf("  共 %d 帧，连接 %d 条，重连 %d 次，续传 %d 帧\n", st.Frames, st.Connections, st.Reconnects, st.Resent)

	exampleutil.Title("会后说话人分离并对齐")
	batch, err := demoBatch{}.Transcribe(ctx, "https://oss.example.com/meeting.wav", speech.BatchOptions{Diarization: true})
	if err != nil {
		log.Fatal(err)
	}
	aligned := speech.AlignSpeakers(realtime, batch)
	var transcript strings.Builder
	for _, s := range aligned {
		line := fmt.Sprintf("[%s] %s", s.Speaker, s.Text)
		fmt.Println(" ", line)
		transcript.WriteString(line + "\n")
	}

	exampleutil.Title("生成结构化纪要")
	llm := exampleutil.LLM(agenttest.TextReply(`{"topic":"十二月退款数据同步","key_figures":["退款率 3.2%","环比下降 0.5 个百分点"],` +
		`"action_items":[{"owner":"spk0","task":"下周把高风险商家名单发给风控"}]}`))
	agent, err := agentkit.New("minutes", agentkit.WithLLM(llm), agentkit.WithSystemPrompt("你是会议纪要助手，只依据转写内容，不编造。"))
	if err != nil {
		log.Fatal(err)
	}
	sum, err := agentkit.Generate[MeetingSummary](ctx, agent, agentkit.RunRequest{Input: "根据以下会议转写生成纪要：\n" + transcript.String()})
	if err != nil {
		log.Fatal(err)
	}
	fmt.Printf("  主题：%s\n  关键数据：%s\n", sum.Topic, strings.Join(sum.KeyFigures, "；"))
	for _, a := range sum.ActionItems {
		fmt.Printf("  待办：%s → %s\n", a.Owner, a.Task)
	}
}

// synthesize 生成交错 PCM16 多声道音频（每句一个音高，句间无静音）。
func synthesize(rate, channels int, d time.Duration) []byte {
	n := int(float64(rate) * d.Seconds())
	out := make([]byte, 0, n*channels*2)
	for i := range n {
		freq := 220.0 * float64(1+(i*10/rate)%3)
		v := int16(6000 * math.Sin(2*math.Pi*freq*float64(i)/float64(rate)))
		for range channels {
			out = binary.LittleEndian.AppendUint16(out, uint16(v))
		}
	}
	return out
}

// demoASR 是按台词脚本工作的演示转写服务：根据帧序号判断属于哪句台词，
// 分段时间相对本连接（与真实厂商一致）；第一条连接在收到 30 帧后断开。
type demoASR struct {
	mu    sync.Mutex
	opens int
}

func (d *demoASR) Capabilities() speech.Capabilities {
	return speech.Capabilities{Streaming: true, SampleRate: 16000}
}

func (d *demoASR) Open(context.Context, speech.TranscribeConfig) (port.TranscribeStream, error) {
	d.mu.Lock()
	defer d.mu.Unlock()
	d.opens++
	s := &demoStream{events: make(chan demoEvent, 256), dropAfter: -1}
	if d.opens == 1 {
		s.dropAfter = 30
	}
	return s, nil
}

type demoEvent struct {
	ev  speech.TranscriptEvent
	err error
}

type demoStream struct {
	mu        sync.Mutex
	events    chan demoEvent
	received  int
	dropAfter int
	dur       time.Duration
	segStart  time.Duration
	cur       int // 当前台词下标，-1 表示无
	started   bool
	acked     uint64
	done      bool
}

func (s *demoStream) Send(_ context.Context, fr speech.AudioFrame) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.done {
		return errors.New("demo: closed")
	}
	if s.received++; s.dropAfter >= 0 && s.received > s.dropAfter {
		s.done = true
		s.events <- demoEvent{err: errors.New("network reset")}
		close(s.events)
		return errors.New("network reset")
	}
	idx := -1
	for i, l := range script {
		if fr.Seq >= l.from && fr.Seq <= l.to {
			idx = i
		}
	}
	if !s.started || idx != s.cur {
		s.started, s.cur, s.segStart = true, idx, s.dur
	}
	s.dur += time.Duration(len(fr.PCM16)/2) * time.Second / 16000
	s.acked = fr.Seq
	if idx < 0 {
		return nil
	}
	l := script[idx]
	runes := []rune(l.text)
	n := len(runes) * int(fr.Seq-l.from+1) / int(l.to-l.from+1)
	final := fr.Seq == l.to
	typ := speech.TranscriptPartial
	if final {
		typ = speech.TranscriptFinal
	}
	s.events <- demoEvent{ev: speech.TranscriptEvent{Type: typ, Segment: speech.Segment{
		ID: fmt.Sprint(idx), Start: s.segStart, End: s.dur, Text: string(runes[:n]), Final: final}}}
	if final {
		s.started = false
	}
	return nil
}

func (s *demoStream) Events() iter.Seq2[speech.TranscriptEvent, error] {
	return func(yield func(speech.TranscriptEvent, error) bool) {
		for e := range s.events {
			if !yield(e.ev, e.err) {
				return
			}
		}
	}
}

func (s *demoStream) LastAckedSeq() uint64 {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.acked
}

func (s *demoStream) Close(context.Context) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if !s.done {
		s.done = true
		close(s.events)
	}
	return nil
}

// demoBatch 模拟录音文件转写：返回带说话人标签的分段（时间与实时字幕略有偏差）。
type demoBatch struct{}

func (demoBatch) Transcribe(context.Context, string, speech.BatchOptions) ([]speech.Segment, error) {
	var out []speech.Segment
	for i, l := range script {
		out = append(out, speech.Segment{
			ID:      fmt.Sprint(i),
			Start:   time.Duration(l.from-1)*100*time.Millisecond + 80*time.Millisecond,
			End:     time.Duration(l.to)*100*time.Millisecond - 50*time.Millisecond,
			Text:    l.text,
			Speaker: l.speaker,
			Final:   true,
		})
	}
	return out, nil
}
