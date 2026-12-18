package agenttest_test

import (
	"encoding/binary"
	"os"
	"path/filepath"
	"testing"
	"time"

	"go.qbxhub.com/agentkit-go/agenttest"
	"go.qbxhub.com/agentkit-go/core/knowledge"
)

func TestFakeTranscriberContract(t *testing.T) {
	finals := agenttest.TranscriberContract{
		Transcriber: &agenttest.FakeTranscriber{},
		Frames:      agenttest.SilentFrames(12, 100*time.Millisecond, 16000),
		WantFinals:  3,
	}.Run(t)
	if finals[2].Text != "11 12" {
		t.Fatalf("finals = %+v", finals)
	}
}

func TestLoadWAVFrames(t *testing.T) {
	// 44.1kHz 立体声、0.5 秒的 WAV。
	pcm := make([]byte, 44100/2*2*2)
	var b []byte
	b = append(b, "RIFF"...)
	b = binary.LittleEndian.AppendUint32(b, uint32(36+len(pcm)))
	b = append(b, "WAVEfmt "...)
	b = binary.LittleEndian.AppendUint32(b, 16)
	b = binary.LittleEndian.AppendUint16(b, 1)
	b = binary.LittleEndian.AppendUint16(b, 2)
	b = binary.LittleEndian.AppendUint32(b, 44100)
	b = binary.LittleEndian.AppendUint32(b, 44100*4)
	b = binary.LittleEndian.AppendUint16(b, 4)
	b = binary.LittleEndian.AppendUint16(b, 16)
	b = append(b, "data"...)
	b = binary.LittleEndian.AppendUint32(b, uint32(len(pcm)))
	b = append(b, pcm...)
	path := filepath.Join(t.TempDir(), "a.wav")
	_ = os.WriteFile(path, b, 0o644)
	frames, err := agenttest.LoadWAVFrames(path, 100*time.Millisecond)
	if err != nil || len(frames) != 5 || len(frames[0].PCM16) != 3200 {
		t.Fatalf("%v %d", err, len(frames))
	}
	if _, err := agenttest.LoadWAVFrames(filepath.Join(t.TempDir(), "x"), time.Second); err == nil {
		t.Fatal("missing file")
	}
}

func TestMemoryVectorStoreContract(t *testing.T) {
	agenttest.VectorStoreContract{Store: knowledge.NewMemoryVectorStore(), Dim: 8}.Run(t)
}
