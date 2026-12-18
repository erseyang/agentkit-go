// Package audio 提供纯 Go 的 PCM16 处理：声道混合、流式重采样与固定时长分帧。
//
// 所有 PCM 数据均为小端 16 位有符号整数。
package audio

import (
	"encoding/binary"
	"errors"
	"math"
	"time"
)

// TargetRate 是转写统一使用的采样率。
const TargetRate = 16000

// BytesPerSample 是 PCM16 单声道每个采样的字节数。
const BytesPerSample = 2

// Duration 返回 PCM16 单声道数据在 rate 采样率下的时长。
func Duration(pcm []byte, rate int) time.Duration {
	return time.Duration(len(pcm)/BytesPerSample) * time.Second / time.Duration(rate)
}

// ToMono 把交错的多声道 PCM16 平均混合为单声道。channels <= 1 时原样返回。
func ToMono(pcm []byte, channels int) []byte {
	if channels <= 1 {
		return pcm
	}
	frame := channels * BytesPerSample
	out := make([]byte, len(pcm)/frame*BytesPerSample)
	for i, j := 0, 0; i+frame <= len(pcm); i, j = i+frame, j+BytesPerSample {
		sum := 0
		for c := range channels {
			sum += int(int16(binary.LittleEndian.Uint16(pcm[i+c*BytesPerSample:])))
		}
		binary.LittleEndian.PutUint16(out[j:], uint16(int16(sum/channels)))
	}
	return out
}

// Resampler 是流式单声道 PCM16 重采样器，可按任意大小的块连续写入。
//
// 每个输出采样由 Blackman 窗 sinc 低通滤波器在对应的分数位置上计算：
// 截止频率取输出（降采样时）或输入（升采样时）奈奎斯特频率的 90%，抑制混叠；
// 滤波器按实际参与的权重归一化，直流电平不变。输出位置用整数精确记录，
// 分块写入与一次写入的输出逐字节一致。
type Resampler struct {
	from, to int
	cutoff   float64 // 截止频率（周期 / 输入采样）
	width    int     // 单侧滤波器长度（输入采样数）
	k        int64   // 已输出的采样数
	base     int64   // buf[0] 对应的输入采样序号
	// taps[phase][j] 是小数相位 phase/to 处、偏移 j-width+1 的输入采样系数。
	taps [][]float64
	buf  []float64
	odd  []byte // 上次写入留下的半个采样
}

// NewResampler 创建 from → to 的重采样器。
func NewResampler(from, to int) (*Resampler, error) {
	if from <= 0 || to <= 0 {
		return nil, errors.New("audio: sample rates must be positive")
	}
	ratio := math.Min(1, float64(to)/float64(from))
	cutoff := 0.5 * ratio * 0.9
	r := &Resampler{from: from, to: to, cutoff: cutoff, width: int(math.Ceil(6 / cutoff))}
	// 输出位置的小数部分以 to/gcd 为周期循环，按相位预先计算滤波系数。
	phases := to / gcd(from, to)
	r.taps = make([][]float64, phases)
	for ph := range phases {
		frac := float64(ph) / float64(phases)
		row := make([]float64, 2*r.width)
		for j := range row {
			row[j] = r.kernel(frac - float64(j-r.width+1))
		}
		r.taps[ph] = row
	}
	return r, nil
}

func gcd(a, b int) int {
	for b != 0 {
		a, b = b, a%b
	}
	return a
}

// kernel 是 Blackman 窗 sinc 低通在距离 d（输入采样）处的系数。
func (r *Resampler) kernel(d float64) float64 {
	w := float64(r.width)
	if math.Abs(d) >= w {
		return 0
	}
	x := 2 * r.cutoff * d
	h := 1.0
	if x != 0 {
		h = math.Sin(math.Pi*x) / (math.Pi * x)
	}
	t := (d + w) / (2 * w)
	return h * (0.42 - 0.5*math.Cos(2*math.Pi*t) + 0.08*math.Cos(4*math.Pi*t))
}

// Write 写入一块 PCM16，返回可以确定的输出。
func (r *Resampler) Write(pcm []byte) []byte {
	if len(r.odd) > 0 {
		pcm = append(r.odd, pcm...)
		r.odd = nil
	}
	if len(pcm)%BytesPerSample != 0 {
		r.odd = append([]byte(nil), pcm[len(pcm)-1:]...)
		pcm = pcm[:len(pcm)-1]
	}
	if r.from == r.to {
		return append([]byte(nil), pcm...)
	}
	for i := 0; i+1 < len(pcm); i += BytesPerSample {
		r.buf = append(r.buf, float64(int16(binary.LittleEndian.Uint16(pcm[i:]))))
	}
	return r.drain(false)
}

// Flush 输出剩余的采样（流结束时调用）。
func (r *Resampler) Flush() []byte {
	if r.from == r.to {
		return nil
	}
	return r.drain(true)
}

// pos 返回下一个输出采样在 buf 中的位置。
func (r *Resampler) pos() float64 {
	return float64(r.k*int64(r.from)-r.base*int64(r.to)) / float64(r.to)
}

func (r *Resampler) drain(final bool) []byte {
	var out []byte
	n := float64(len(r.buf))
	for {
		p := r.pos()
		if final {
			if p >= n {
				break
			}
		} else if p+float64(r.width) >= n {
			break
		}
		out = binary.LittleEndian.AppendUint16(out, uint16(clamp16(r.filter(p))))
		r.k++
	}
	// 丢弃不再需要的输入。
	if drop := int(math.Floor(r.pos())) - r.width; drop > 0 {
		drop = min(drop, len(r.buf))
		r.buf = append(r.buf[:0], r.buf[drop:]...)
		r.base += int64(drop)
	}
	return out
}

// filter 计算下一个输出采样（位置 p）处的低通插值。
func (r *Resampler) filter(p float64) float64 {
	num := r.k * int64(r.from)
	phases := int64(len(r.taps))
	step := int64(r.to) / phases
	row := r.taps[(num%int64(r.to))/step]
	ip := int(math.Floor(p))
	var sum, norm float64
	for j, h := range row {
		i := ip + j - r.width + 1
		if i < 0 || i >= len(r.buf) || h == 0 {
			continue
		}
		sum += r.buf[i] * h
		norm += h
	}
	if norm == 0 {
		return 0
	}
	return sum / norm
}

func clamp16(v float64) int16 {
	v = math.Round(v)
	switch {
	case v > math.MaxInt16:
		return math.MaxInt16
	case v < math.MinInt16:
		return math.MinInt16
	}
	return int16(v)
}

// Resample 一次性重采样单声道 PCM16。
func Resample(pcm []byte, from, to int) ([]byte, error) {
	r, err := NewResampler(from, to)
	if err != nil {
		return nil, err
	}
	return append(r.Write(pcm), r.Flush()...), nil
}

// Frame 是一帧音频：递增序号、流内时间偏移与 PCM16 数据。
type Frame struct {
	Seq    uint64
	Offset time.Duration
	PCM16  []byte
}

// Framer 把连续的单声道 PCM16 切成固定时长的帧，并分配递增序号与时间偏移。
type Framer struct {
	frameBytes int
	rate       int
	seq        uint64
	offset     time.Duration
	buf        []byte
}

// NewFramer 创建分帧器。frame 通常取 100ms（实时转写推荐 40~200ms）。
func NewFramer(rate int, frame time.Duration) (*Framer, error) {
	n := int(int64(rate) * int64(frame) / int64(time.Second))
	if rate <= 0 || n <= 0 {
		return nil, errors.New("audio: invalid frame size")
	}
	return &Framer{frameBytes: n * BytesPerSample, rate: rate}, nil
}

// Write 追加 PCM 数据，返回凑满的帧。
func (f *Framer) Write(pcm []byte) []Frame {
	f.buf = append(f.buf, pcm...)
	var out []Frame
	for len(f.buf) >= f.frameBytes {
		out = append(out, f.emit(f.buf[:f.frameBytes]))
		f.buf = f.buf[f.frameBytes:]
	}
	if len(f.buf) == 0 {
		f.buf = nil
	}
	return out
}

// Flush 输出不足一帧的剩余数据（可能为空）。
func (f *Framer) Flush() []Frame {
	if len(f.buf) < BytesPerSample {
		f.buf = nil
		return nil
	}
	fr := f.emit(f.buf[:len(f.buf)/BytesPerSample*BytesPerSample])
	f.buf = nil
	return []Frame{fr}
}

func (f *Framer) emit(pcm []byte) Frame {
	f.seq++
	fr := Frame{Seq: f.seq, Offset: f.offset, PCM16: append([]byte(nil), pcm...)}
	f.offset += Duration(pcm, f.rate)
	return fr
}
