// Package memory 提供仓储与 EventSink 的内存实现，供单测与本地示例开箱即用。
//
// 所有实现并发安全，读写均做深拷贝，调用方拿到的对象与内部状态互不影响。
// 数据只存在于当前进程，不适合多副本部署；生产环境请实现对应端口
// （如基于 PostgreSQL 的 RunRepository、基于 Redis Stream 的 EventSink）。
package memory

import (
	"encoding/json"
)

// Store 汇总全部内存实现。
type Store struct {
	Runs      *RunRepository
	Approvals *ApprovalRepository
	Sessions  *SessionRepository
	Events    *EventSink
}

// NewStore 创建一组空的内存仓储。
func NewStore() *Store {
	return &Store{
		Runs:      NewRunRepository(),
		Approvals: NewApprovalRepository(),
		Sessions:  NewSessionRepository(),
		Events:    NewEventSink(),
	}
}

// clone 通过 JSON 往返深拷贝。聚合都是可 JSON 序列化的纯数据。
func clone[T any](v *T) *T {
	b, err := json.Marshal(v)
	if err != nil {
		panic("memory: clone: " + err.Error())
	}
	out := new(T)
	if err := json.Unmarshal(b, out); err != nil {
		panic("memory: clone: " + err.Error())
	}
	return out
}
