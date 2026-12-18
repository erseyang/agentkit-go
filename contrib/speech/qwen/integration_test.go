//go:build integration

package qwen

import (
	"context"
	"encoding/binary"
	"errors"
	"os"
	"testing"
	"time"

	"go.qbxhub.com/agentkit-go/app/transcribe"
	"go.qbxhub.com/agentkit-go/core/speech"
)

// 真实调用百炼语音识别。配置（可写在仓库根目录 .env，make integration 会加载）：
//
//	DASHSCOPE_API_KEY      必填
//	QWEN_ASR_WAV           本地 PCM16 WAV 文件（任意采样率 / 声道），用于实时识别
//	QWEN_ASR_AUDIO_URL     公网可访问的音频 URL（多人对话更佳），用于录音文件识别 + 说话人分离
//	QWEN_ASR_REALTIME_URL  可选：工作空间专属 WebSocket 地址
//	QWEN_ASR_BASE_URL      可选：工作空间专属 HTTP 地址

func apiKey(t *testing.T) string {
	k := os.Getenv("DASHSCOPE_API_KEY")
	if k == "" {
		t.Skip("DASHSCOPE_API_KEY not set")
	}
	return k
}

// readWAV 解析 PCM16 WAV，返回采样率、声道数与音频数据。
func readWAV(path string) (rate, channels int, pcm []byte, err error) {
	b, err := os.ReadFile(path)
	if err != nil {
		return 0, 0, nil, err
	}
	if len(b) < 12 || string(b[0:4]) != "RIFF" || string(b[8:12]) != "WAVE" {
		return 0, 0, nil, errors.New("not a WAV file")
	}
	for i := 12; i+8 <= len(b); {
		id, size := string(b[i:i+4]), int(binary.LittleEndian.Uint32(b[i+4:]))
		body := b[i+8 : min(len(b), i+8+size)]
		switch id {
		case "fmt ":
			if binary.LittleEndian.Uint16(body[0:]) != 1 || binary.LittleEndian.Uint16(body[14:]) != 16 {
				return 0, 0, nil, errors.New("only PCM16 WAV is supported")
			}
			channels = int(binary.LittleEndian.Uint16(body[2:]))
			rate = int(binary.LittleEndian.Uint32(body[4:]))
		case "data":
			pcm = body
		}
		i += 8 + size + size%2
	}
	if rate == 0 || pcm == nil {
		return 0, 0, nil, errors.New("missing fmt or data chunk")
	}
	return rate, channels, pcm, nil
}

func TestIntegrationRealtime(t *testing.T) {
	key := apiKey(t)
	path := os.Getenv("QWEN_ASR_WAV")
	if path == "" {
		t.Skip("QWEN_ASR_WAV not set")
	}
	rate, channels, pcm, err := readWAV(path)
	if err != nil {
		t.Fatal(err)
	}
	rt, err := NewRealtime(RealtimeConfig{APIKey: key, URL: os.Getenv("QWEN_ASR_REALTIME_URL")})
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Minute)
	defer cancel()
	sess, err := transcribe.Open(ctx, transcribe.Config{Transcriber: rt})
	if err != nil {
		t.Fatal(err)
	}
	done := make(chan []speech.Segment)
	go func() {
		var finals []speech.Segment
		for ev, err := range sess.Events() {
			if err != nil {
				t.Error(err)
				break
			}
			if ev.Type == speech.TranscriptFinal {
				t.Logf("[%s-%s] %s", ev.Segment.Start, ev.Segment.End, ev.Segment.Text)
				finals = append(finals, ev.Segment)
			}
		}
		done <- finals
	}()
	in, _ := transcribe.NewInput(rate, channels, 100*time.Millisecond)
	chunk := rate * channels * 2 / 10
	for i := 0; i < len(pcm); i += chunk {
		for _, fr := range in.Write(pcm[i:min(i+chunk, len(pcm))]) {
			if err := sess.Send(ctx, fr); err != nil {
				t.Fatal(err)
			}
			time.Sleep(20 * time.Millisecond) // 约 5 倍实时速度
		}
	}
	for _, fr := range in.Flush() {
		_ = sess.Send(ctx, fr)
	}
	if err := sess.Close(ctx); err != nil {
		t.Fatal(err)
	}
	finals := <-done
	if len(finals) == 0 {
		t.Fatal("no final segments")
	}
	for i := 1; i < len(finals); i++ {
		if finals[i].Start < finals[i-1].End {
			t.Fatalf("timeline not monotonic at %d: %+v", i, finals)
		}
	}
}

func TestIntegrationBatchDiarization(t *testing.T) {
	key := apiKey(t)
	url := os.Getenv("QWEN_ASR_AUDIO_URL")
	if url == "" {
		t.Skip("QWEN_ASR_AUDIO_URL not set")
	}
	b, err := NewBatch(BatchConfig{APIKey: key, BaseURL: os.Getenv("QWEN_ASR_BASE_URL")})
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Minute)
	defer cancel()
	segs, err := b.Transcribe(ctx, url, speech.BatchOptions{Diarization: true})
	if err != nil {
		t.Fatal(err)
	}
	if len(segs) == 0 {
		t.Fatal("no segments")
	}
	speakers := map[string]bool{}
	for _, s := range segs {
		t.Logf("[%s-%s] %s: %s", s.Start, s.End, s.Speaker, s.Text)
		speakers[s.Speaker] = true
	}
	if speakers[""] {
		t.Fatal("diarization enabled but some segments have no speaker")
	}
}
