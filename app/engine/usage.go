package engine

import (
	"sync"

	"go.qbxhub.com/agentkit-go/core/conversation"
	"go.qbxhub.com/agentkit-go/core/run"
)

// usageMeter 汇总一个运行全部后代子运行的用量。并行的子 Agent 会同时写入。
type usageMeter struct {
	mu  sync.Mutex
	sum conversation.Usage
}

func newUsageMeter(initial conversation.Usage) *usageMeter { return &usageMeter{sum: initial} }

func (m *usageMeter) add(u conversation.Usage) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.sum = m.sum.Add(u)
}

func (m *usageMeter) get() conversation.Usage {
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.sum
}

// settleUsage 在运行结束或挂起时返回含后代的累计用量，并计入父运行。
//
// 用量是跨挂起累计的，而挂起前的部分已在当时计入父运行，因此这里只补记新增部分。
func (x *execution) settleUsage(own conversation.Usage) conversation.Usage {
	total := own.Add(x.children.get())
	if x.parentUsage != nil {
		x.parentUsage.add(total.Sub(x.counted))
	}
	return total
}

// checkpointUsage 返回挂起快照中的自身用量与含后代用量，用于挂起期间被取消或过期的运行。
func checkpointUsage(cp *run.Checkpoint) (own, total *conversation.Usage) {
	if cp == nil {
		cp = &run.Checkpoint{}
	}
	u, t := cp.Usage, cp.Usage.Add(cp.ChildUsage)
	return &u, &t
}
