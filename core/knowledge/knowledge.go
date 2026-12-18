// Package knowledge 定义知识上下文（RAG）：文档、片段、检索查询与文本切分。
//
// 向量存储（VectorStore）与检索（Retriever）的接口与内存实现也在本包；
// pgvector、Qdrant 等实现放在 contrib 子模块。
package knowledge

import (
	"errors"
	"fmt"
	"strings"
	"unicode"
	"unicode/utf8"
)

// Document 是待入库的原始文档。
type Document struct {
	ID       string            `json:"id"`
	Title    string            `json:"title,omitempty"`
	Source   string            `json:"source,omitempty"` // 来源（URL、文件路径、系统编号），用于引用
	Text     string            `json:"text"`
	Metadata map[string]string `json:"metadata,omitempty"` // 过滤条件（租户、类别、权限组等）
}

// Chunk 是文档切分后的检索单元。检索结果中 Score 为相似度（越大越相关，余弦相似度在 [-1, 1]）。
type Chunk struct {
	ID       string            `json:"id"`
	DocID    string            `json:"doc_id"`
	Index    int               `json:"index"`
	Title    string            `json:"title,omitempty"`
	Source   string            `json:"source,omitempty"`
	Text     string            `json:"text"`
	Metadata map[string]string `json:"metadata,omitempty"`
	Score    float64           `json:"score,omitempty"`
}

// Query 是一次检索。
type Query struct {
	Text string
	// TopK 默认 5。
	TopK int
	// Filter 要求片段的 Metadata 中这些键值全部相等（如 tenant=t1）。
	Filter map[string]string
	// MinScore 过滤相似度低于该值的片段，0 表示不过滤。
	MinScore float64
}

// Normalize 补齐默认值。
func (q Query) Normalize() Query {
	if q.TopK <= 0 {
		q.TopK = 5
	}
	return q
}

// Matches 报告片段元数据是否满足过滤条件。
func (q Query) Matches(meta map[string]string) bool {
	for k, v := range q.Filter {
		if meta[k] != v {
			return false
		}
	}
	return true
}

// ErrInvalidDocument 表示文档缺少必填字段。
var ErrInvalidDocument = errors.New("knowledge: invalid document")

// Splitter 把文档切成片段：优先在段落、句子边界处断开，单片不超过 Size 个字符，
// 相邻片段重叠约 Overlap 个字符以保留上下文。
type Splitter struct {
	Size    int // 默认 500 字符
	Overlap int // 默认 min(50, Size/10)；小于 0 表示不重叠
}

// Split 切分文档。片段 ID 为 "<文档ID>#<序号>"，元数据复制自文档。
func (s Splitter) Split(doc Document) ([]Chunk, error) {
	if doc.ID == "" || strings.TrimSpace(doc.Text) == "" {
		return nil, fmt.Errorf("%w: id and text are required", ErrInvalidDocument)
	}
	size, overlap := s.Size, s.Overlap
	if size <= 0 {
		size = 500
	}
	switch {
	case overlap == 0:
		overlap = min(50, size/10)
	case overlap < 0:
		overlap = 0
	case overlap >= size/2:
		overlap = size / 5
	}
	var texts []string
	for _, para := range paragraphs(doc.Text) {
		texts = append(texts, pack(sentences(para), size, overlap)...)
	}
	// 合并过短的相邻段落片段，减少碎片。
	var merged []string
	for _, t := range texts {
		if n := len(merged); n > 0 && utf8.RuneCountInString(merged[n-1])+utf8.RuneCountInString(t)+1 <= size {
			merged[n-1] += "\n" + t
			continue
		}
		merged = append(merged, t)
	}
	out := make([]Chunk, len(merged))
	for i, t := range merged {
		out[i] = Chunk{
			ID: fmt.Sprintf("%s#%d", doc.ID, i), DocID: doc.ID, Index: i,
			Title: doc.Title, Source: doc.Source, Text: t, Metadata: cloneMeta(doc.Metadata),
		}
	}
	return out, nil
}

func cloneMeta(m map[string]string) map[string]string {
	if m == nil {
		return nil
	}
	out := make(map[string]string, len(m))
	for k, v := range m {
		out[k] = v
	}
	return out
}

func paragraphs(text string) []string {
	text = strings.ReplaceAll(text, "\r\n", "\n")
	var out []string
	for _, p := range strings.Split(text, "\n\n") {
		if p = strings.TrimSpace(p); p != "" {
			out = append(out, p)
		}
	}
	return out
}

// sentences 在中英文句末标点与换行处切分（标点保留在句尾）。
func sentences(p string) []string {
	var out []string
	var b strings.Builder
	runes := []rune(p)
	for i, r := range runes {
		b.WriteRune(r)
		end := strings.ContainsRune("。！？；!?;\n", r) ||
			r == '.' && (i+1 == len(runes) || unicode.IsSpace(runes[i+1]))
		if end {
			if t := strings.TrimSpace(b.String()); t != "" {
				out = append(out, t)
			}
			b.Reset()
		}
	}
	if t := strings.TrimSpace(b.String()); t != "" {
		out = append(out, t)
	}
	return out
}

// sep 返回拼接两段文本时的分隔：两侧都是拉丁文字时用空格，中日韩文本直接相连。
func sep(a, b []rune) []rune {
	if len(a) == 0 || len(b) == 0 {
		return nil
	}
	if a[len(a)-1] < 0x2E80 && b[0] < 0x2E80 {
		return []rune{' '}
	}
	return nil
}

// pack 把句子装进不超过 size 的片段；超长句子按字符硬切。相邻片段重叠 overlap 个字符。
func pack(sents []string, size, overlap int) []string {
	var units []string
	for _, s := range sents {
		r := []rune(s)
		for len(r) > size {
			units = append(units, string(r[:size]))
			r = r[size-overlap:]
		}
		units = append(units, string(r))
	}
	var out []string
	var cur []rune
	for _, u := range units {
		ur := []rune(u)
		if len(cur) > 0 && len(cur)+len(sep(cur, ur))+len(ur) > size {
			out = append(out, string(cur))
			cur = append([]rune(nil), cur[max(0, len(cur)-overlap):]...)
			// 重叠尾部加上新句子仍超长时放弃重叠。
			if len(cur)+len(sep(cur, ur))+len(ur) > size {
				cur = nil
			}
		}
		if len(cur) > 0 {
			cur = append(cur, sep(cur, ur)...)
		}
		cur = append(cur, ur...)
	}
	if len(cur) > 0 {
		out = append(out, string(cur))
	}
	return out
}
