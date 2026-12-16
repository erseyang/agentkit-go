package port

import (
	"context"
	"iter"

	"go.qbxhub.com/agentkit-go/domain/speech"
)

// Transcriber 是实时流式转写端口。
type Transcriber interface {
	Capabilities() speech.Capabilities
	Open(ctx context.Context, cfg speech.TranscribeConfig) (TranscribeStream, error)
}

// TranscribeStream 是一条转写长连接。
type TranscribeStream interface {
	Send(ctx context.Context, frame speech.AudioFrame) error
	Events() iter.Seq2[speech.TranscriptEvent, error] // partial / final / reconnecting / closed
	LastAckedSeq() uint64
	Close(ctx context.Context) error
}

// BatchTranscriber 是录音文件高精度转写端口（通常开启说话人分离）。
type BatchTranscriber interface {
	Capabilities() speech.Capabilities
	Transcribe(ctx context.Context, audioURI string, opts speech.BatchOptions) ([]speech.Segment, error)
}

// RealtimeProvider 是双向实时语音对话端口（M5 预留，暂不定义方法）。
type RealtimeProvider interface {
	Capabilities() speech.Capabilities
}
