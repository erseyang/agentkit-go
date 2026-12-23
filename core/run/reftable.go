package run

import (
	"maps"
	"slices"
	"sync"
)

// RefTable 是整棵父子调用树共享的引用表，为检索命中的片段与工具附带的引用分配从 1 开始、
// 不重复的编号，并发安全。子 Agent 复用父 Run 的同一个 *RefTable，
// 因此子 Agent 回答中的 [编号] 在父 Agent 中含义不变。
type RefTable struct {
	mu   sync.Mutex
	refs []RetrievedRef
	last int
}

// NewRefTable 创建引用表；refs 非空时从中恢复（挂起恢复时使用），编号继续累加。
func NewRefTable(refs []RetrievedRef) *RefTable {
	t := &RefTable{refs: cloneRefs(refs)}
	for _, r := range refs {
		t.last = max(t.last, r.Index)
	}
	return t
}

// Reserve 保证之后分配的新编号大于 last。
func (t *RefTable) Reserve(last int) {
	t.mu.Lock()
	defer t.mu.Unlock()
	t.last = max(t.last, last)
}

// Assign 按顺序填写 refs 的 Index。同一片段（ID、DocID 与 Metadata 均相同）再次命中时
// 沿用原编号，表中保留首次命中的信息；ID 为空的片段无法判断是否重复，总是分配新编号。
// Metadata 参与比较，是因为文档更新后片段 ID 可能不变，而两个版本不能共用一条引用。
// 工具附带的引用另需 Source 相同（为空时工具名相同），且不与知识库片段合并。
func (t *RefTable) Assign(refs []RetrievedRef) {
	t.mu.Lock()
	defer t.mu.Unlock()
	for i := range refs {
		r := &refs[i]
		if j := slices.IndexFunc(t.refs, func(o RetrievedRef) bool { return sameChunk(o, *r) }); j >= 0 {
			r.Index = t.refs[j].Index
			continue
		}
		t.last++
		r.Index = t.last
		t.refs = append(t.refs, cloneRef(*r))
	}
}

// Refs 返回引用表的副本，按编号升序。
func (t *RefTable) Refs() []RetrievedRef {
	t.mu.Lock()
	defer t.mu.Unlock()
	return cloneRefs(t.refs)
}

func sameChunk(a, b RetrievedRef) bool {
	if a.ID == "" || a.ID != b.ID || a.DocID != b.DocID || a.External != b.External || !maps.Equal(a.Metadata, b.Metadata) {
		return false
	}
	if a.Tool == "" || b.Tool == "" {
		return a.Tool == b.Tool
	}
	// 不同工具的 ID 可能只在各自范围内唯一（如都从 1 编号），没有 Source 佐证时不合并。
	return a.Source == b.Source && (a.Source != "" || a.Tool == b.Tool)
}

func cloneRef(r RetrievedRef) RetrievedRef {
	r.Metadata = maps.Clone(r.Metadata)
	return r
}

func cloneRefs(refs []RetrievedRef) []RetrievedRef {
	if len(refs) == 0 {
		return nil
	}
	out := make([]RetrievedRef, len(refs))
	for i, r := range refs {
		out[i] = cloneRef(r)
	}
	return out
}
