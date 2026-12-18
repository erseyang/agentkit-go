package agenttest

import (
	"context"
	"hash/fnv"
	"math"
	"strings"
	"sync/atomic"
	"unicode"

	"go.qbxhub.com/agentkit-go/port"
)

// HashEmbedder 是确定性的离线向量化：把文本的字符二元组哈希到固定维度并归一化。
// 用词相近的文本得到相近的向量，足以在单测与示例中演示检索，无需网络与模型。
type HashEmbedder struct {
	Dim   int // 默认 256
	calls atomic.Int64
}

var _ port.Embedder = (*HashEmbedder)(nil)

// Calls 返回 Embed 的调用次数。
func (h *HashEmbedder) Calls() int { return int(h.calls.Load()) }

// Embed 实现 port.Embedder。
func (h *HashEmbedder) Embed(_ context.Context, texts []string, _ port.EmbedKind) ([][]float32, error) {
	h.calls.Add(1)
	dim := h.Dim
	if dim <= 0 {
		dim = 256
	}
	out := make([][]float32, len(texts))
	for i, t := range texts {
		v := make([]float32, dim)
		var runes []rune
		for _, r := range strings.ToLower(t) {
			if unicode.IsLetter(r) || unicode.IsDigit(r) {
				runes = append(runes, r)
			}
		}
		for j := range runes {
			end := min(j+2, len(runes))
			f := fnv.New32a()
			_, _ = f.Write([]byte(string(runes[j:end])))
			v[f.Sum32()%uint32(dim)]++
		}
		var n float64
		for _, x := range v {
			n += float64(x * x)
		}
		if n > 0 {
			n = math.Sqrt(n)
			for k := range v {
				v[k] = float32(float64(v[k]) / n)
			}
		}
		out[i] = v
	}
	return out, nil
}
