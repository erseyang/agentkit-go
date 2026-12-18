package agenttest

import (
	"encoding/binary"
	"errors"
	"os"
	"time"

	"go.qbxhub.com/agentkit-go/app/transcribe"
	"go.qbxhub.com/agentkit-go/core/speech"
)

// ReadWAV 解析 PCM16 WAV 文件，返回采样率、声道数与交错的音频数据。
func ReadWAV(path string) (rate, channels int, pcm []byte, err error) {
	b, err := os.ReadFile(path)
	if err != nil {
		return 0, 0, nil, err
	}
	if len(b) < 12 || string(b[0:4]) != "RIFF" || string(b[8:12]) != "WAVE" {
		return 0, 0, nil, errors.New("agenttest: not a WAV file")
	}
	for i := 12; i+8 <= len(b); {
		id, size := string(b[i:i+4]), int(binary.LittleEndian.Uint32(b[i+4:]))
		body := b[i+8 : min(len(b), i+8+size)]
		switch id {
		case "fmt ":
			if len(body) < 16 || binary.LittleEndian.Uint16(body[0:]) != 1 || binary.LittleEndian.Uint16(body[14:]) != 16 {
				return 0, 0, nil, errors.New("agenttest: only PCM16 WAV is supported")
			}
			channels = int(binary.LittleEndian.Uint16(body[2:]))
			rate = int(binary.LittleEndian.Uint32(body[4:]))
		case "data":
			pcm = body
		}
		i += 8 + size + size%2
	}
	if rate == 0 || pcm == nil {
		return 0, 0, nil, errors.New("agenttest: WAV missing fmt or data chunk")
	}
	return rate, channels, pcm, nil
}

// LoadWAVFrames 读取 PCM16 WAV 并转换为 16kHz 单声道定长帧（用于转写测试）。
func LoadWAVFrames(path string, frame time.Duration) ([]speech.AudioFrame, error) {
	rate, channels, pcm, err := ReadWAV(path)
	if err != nil {
		return nil, err
	}
	in, err := transcribe.NewInput(rate, channels, frame)
	if err != nil {
		return nil, err
	}
	return append(in.Write(pcm), in.Flush()...), nil
}
