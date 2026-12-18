package audio

import (
	"bytes"
	"encoding/binary"
	"math"
	"testing"
	"time"
)

func sine(rate int, freq float64, d time.Duration, amp float64) []byte {
	n := int(float64(rate) * d.Seconds())
	out := make([]byte, 0, n*2)
	for i := range n {
		v := amp * math.Sin(2*math.Pi*freq*float64(i)/float64(rate))
		out = binary.LittleEndian.AppendUint16(out, uint16(int16(v)))
	}
	return out
}

func samples(pcm []byte) []float64 {
	out := make([]float64, len(pcm)/2)
	for i := range out {
		out[i] = float64(int16(binary.LittleEndian.Uint16(pcm[i*2:])))
	}
	return out
}

func rms(x []float64) float64 {
	s := 0.0
	for _, v := range x {
		s += v * v
	}
	return math.Sqrt(s / float64(len(x)))
}

// zeroCrossings 估算频率：每个周期两次过零。
func zeroCrossings(x []float64) int {
	n := 0
	for i := 1; i < len(x); i++ {
		if (x[i-1] < 0) != (x[i] < 0) {
			n++
		}
	}
	return n
}

func TestResampleRates(t *testing.T) {
	for _, from := range []int{48000, 44100, 24000, 8000} {
		in := sine(from, 440, time.Second, 10000)
		out, err := Resample(in, from, TargetRate)
		if err != nil {
			t.Fatal(err)
		}
		got := len(out) / 2
		if math.Abs(float64(got-TargetRate)) > 2 {
			t.Errorf("%d: %d samples, want ~16000", from, got)
		}
		s := samples(out)
		// 440Hz 一秒约 880 次过零；幅度基本保持（440Hz 远低于截止频率）。
		if zc := zeroCrossings(s); math.Abs(float64(zc-880)) > 4 {
			t.Errorf("%d: zero crossings %d, want ~880", from, zc)
		}
		if r := rms(s[100 : len(s)-100]); math.Abs(r-10000/math.Sqrt2) > 300 {
			t.Errorf("%d: rms %.0f", from, r)
		}
	}
}

func TestResampleAntiAliasAndDC(t *testing.T) {
	// 12kHz 高于 16k 的奈奎斯特频率，不滤波会混叠成 4kHz；要求衰减 20dB 以上。
	hi, _ := Resample(sine(48000, 12000, time.Second, 10000), 48000, TargetRate)
	if r := rms(samples(hi)); r > 707 {
		t.Errorf("high frequency not attenuated: rms %.0f", r)
	}
	dc := bytes.Repeat(binary.LittleEndian.AppendUint16(nil, uint16(int16(1234))), 4410)
	out, _ := Resample(dc, 44100, TargetRate)
	for i, v := range samples(out) {
		if v != 1234 {
			t.Fatalf("DC level changed at %d: %v", i, v)
		}
	}
	// 削顶保护。
	loud := bytes.Repeat(binary.LittleEndian.AppendUint16(nil, uint16(int16(math.MaxInt16))), 300)
	out, _ = Resample(loud, 24000, TargetRate)
	if samples(out)[10] != math.MaxInt16 {
		t.Fatal("clamp")
	}
}

func TestResamplerChunkedEqualsOneShot(t *testing.T) {
	in := sine(44100, 1000, 500*time.Millisecond, 8000)
	want, _ := Resample(in, 44100, TargetRate)
	r, _ := NewResampler(44100, TargetRate)
	var got []byte
	for i := 0; i < len(in); {
		n := min(len(in)-i, 1+(i*7)%997) // 不规则块大小，含奇数字节
		got = append(got, r.Write(in[i:i+n])...)
		i += n
	}
	got = append(got, r.Flush()...)
	if !bytes.Equal(got, want) {
		t.Fatalf("chunked output differs: %d vs %d bytes", len(got), len(want))
	}
	if same, _ := Resample(in, 16000, 16000); !bytes.Equal(same, in) {
		t.Fatal("same rate must be identity")
	}
	if _, err := NewResampler(0, 16000); err == nil {
		t.Fatal("invalid rate")
	}
}

func TestToMono(t *testing.T) {
	var st []byte
	for _, v := range []int16{100, 300, -200, -400} {
		st = binary.LittleEndian.AppendUint16(st, uint16(v))
	}
	m := samples(ToMono(st, 2))
	if len(m) != 2 || m[0] != 200 || m[1] != -300 {
		t.Fatalf("%v", m)
	}
}

func TestFramer(t *testing.T) {
	f, err := NewFramer(TargetRate, 100*time.Millisecond)
	if err != nil {
		t.Fatal(err)
	}
	pcm := make([]byte, 16000*2*25/100) // 250ms
	var frames = f.Write(pcm[:1000])
	frames = append(frames, f.Write(pcm[1000:])...)
	frames = append(frames, f.Flush()...)
	if len(frames) != 3 {
		t.Fatalf("frames = %d", len(frames))
	}
	for i, fr := range frames {
		if fr.Seq != uint64(i+1) || fr.Offset != time.Duration(i)*100*time.Millisecond {
			t.Fatalf("frame %d: seq %d offset %s", i, fr.Seq, fr.Offset)
		}
	}
	if len(frames[2].PCM16) != 1600 || Duration(frames[2].PCM16, TargetRate) != 50*time.Millisecond {
		t.Fatalf("last frame %d bytes", len(frames[2].PCM16))
	}
	if f.Flush() != nil {
		t.Fatal("empty flush")
	}
}
