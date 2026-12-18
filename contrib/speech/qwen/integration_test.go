//go:build integration

package qwen

import (
	"context"
	"os"
	"testing"
	"time"

	"go.qbxhub.com/agentkit-go/agenttest"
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

func TestIntegrationRealtime(t *testing.T) {
	key := apiKey(t)
	path := os.Getenv("QWEN_ASR_WAV")
	if path == "" {
		t.Skip("QWEN_ASR_WAV not set")
	}
	frames, err := agenttest.LoadWAVFrames(path, 100*time.Millisecond)
	if err != nil {
		t.Fatal(err)
	}
	rt, err := NewRealtime(RealtimeConfig{APIKey: key, URL: os.Getenv("QWEN_ASR_REALTIME_URL")})
	if err != nil {
		t.Fatal(err)
	}
	// 与 contrib/speech/openai 共用的契约测试集；约 5 倍实时速度发送。
	finals := agenttest.TranscriberContract{Transcriber: rt, Frames: frames, WantFinals: 1, Pace: 20 * time.Millisecond}.Run(t)
	for _, s := range finals {
		t.Logf("[%s-%s] %s", s.Start, s.End, s.Text)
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
