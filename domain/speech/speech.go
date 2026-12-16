// Package speech 定义语音上下文：音频帧、转写分段、转写事件与说话人对齐。
package speech

import "time"

// AudioFrame 是标准化输入帧：PCM16 / 单声道 / 16kHz。
type AudioFrame struct {
	Seq    uint64        // 递增帧序号：断线续传与幂等去重
	Offset time.Duration // 流内相对时间偏移：跨连接续接时保持时间轴连续
	PCM16  []byte
}

// Segment 是一段转写文本。
type Segment struct {
	ID      string        `json:"id,omitempty"`
	Start   time.Duration `json:"start"`
	End     time.Duration `json:"end"`
	Text    string        `json:"text"`
	Speaker string        `json:"speaker,omitempty"`
	Final   bool          `json:"final"`
}

// TranscriptEventType 是转写事件类型。
type TranscriptEventType string

const (
	TranscriptPartial      TranscriptEventType = "partial"
	TranscriptFinal        TranscriptEventType = "final"
	TranscriptReconnecting TranscriptEventType = "reconnecting"
	TranscriptClosed       TranscriptEventType = "closed"
)

// TranscriptEvent 是流式转写事件。partial 与 final 按 Segment.ID 原地替换。
type TranscriptEvent struct {
	Type    TranscriptEventType `json:"type"`
	Segment Segment             `json:"segment"`
}

// Capabilities 描述转写厂商能力。
type Capabilities struct {
	Streaming            bool
	Diarization          bool
	StreamingDiarization bool          // 预留：实时流原生说话人分离
	SampleRate           int           // 厂商要求的采样率
	MaxSessionDuration   time.Duration // 单连接最长时长，0 表示不限；到期由 app/transcribe 自动续接
}

// TranscribeConfig 是流式转写配置。
type TranscribeConfig struct {
	Language   string
	SampleRate int
	Hotwords   []string
}

// BatchOptions 是录音文件转写配置。
type BatchOptions struct {
	Language        string
	Diarization     bool
	SpeakerCountMin int
	SpeakerCountMax int
}
