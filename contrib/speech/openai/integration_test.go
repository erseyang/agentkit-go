//go:build integration

package openai

import (
	"context"
	"os"
	"testing"
	"time"

	"go.qbxhub.com/agentkit-go/agenttest"
	"go.qbxhub.com/agentkit-go/core/speech"
)

// 真实调用 OpenAI 语音转写。配置（可写在仓库根目录 .env，make contrib-integration 会加载）：
//
//	OPENAI_API_KEY        必填
//	OPENAI_ASR_WAV        本地 PCM16 WAV（任意采样率 / 声道），用于实时转写契约测试
//	OPENAI_ASR_AUDIO      本地路径或 http(s) 地址（≤25MB，多人对话更佳），用于文件转写 + 说话人分离
//	OPENAI_ASR_MODEL      可选：实时转写模型，默认 gpt-live-transcribe

func apiKey(t *testing.T) string {
	k := os.Getenv("OPENAI_API_KEY")
	if k == "" {
		t.Skip("OPENAI_API_KEY not set")
	}
	return k
}

func TestIntegrationRealtime(t *testing.T) {
	key := apiKey(t)
	path := os.Getenv("OPENAI_ASR_WAV")
	if path == "" {
		t.Skip("OPENAI_ASR_WAV not set")
	}
	frames, err := agenttest.LoadWAVFrames(path, 100*time.Millisecond)
	if err != nil {
		t.Fatal(err)
	}
	rt, err := NewRealtime(RealtimeConfig{APIKey: key, Model: os.Getenv("OPENAI_ASR_MODEL")})
	if err != nil {
		t.Fatal(err)
	}
	// 与 contrib/speech/qwen 共用的契约测试集；约 5 倍实时速度发送。
	finals := agenttest.TranscriberContract{Transcriber: rt, Frames: frames, WantFinals: 1, Pace: 20 * time.Millisecond}.Run(t)
	for _, s := range finals {
		t.Logf("[%s-%s] %s", s.Start, s.End, s.Text)
	}
}

func TestIntegrationBatchDiarization(t *testing.T) {
	key := apiKey(t)
	audio := os.Getenv("OPENAI_ASR_AUDIO")
	if audio == "" {
		t.Skip("OPENAI_ASR_AUDIO not set")
	}
	b, err := NewBatch(BatchConfig{APIKey: key})
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Minute)
	defer cancel()
	segs, err := b.Transcribe(ctx, audio, speech.BatchOptions{Diarization: true})
	if err != nil {
		t.Fatal(err)
	}
	if len(segs) == 0 {
		t.Fatal("no segments")
	}
	for i, s := range segs {
		t.Logf("[%s-%s] %s: %s", s.Start, s.End, s.Speaker, s.Text)
		if s.Speaker == "" || s.End < s.Start || i > 0 && s.Start < segs[i-1].Start {
			t.Fatalf("segment %d invalid: %+v", i, s)
		}
	}
}
