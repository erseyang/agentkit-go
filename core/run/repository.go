package run

import "context"

// Repository 是 Run 聚合的仓储端口。实现必须返回副本，避免调用方共享内部状态。
type Repository interface {
	// Create 保存新运行；ID 已存在时返回 ErrAlreadyExists。
	Create(ctx context.Context, r *Run) error
	Get(ctx context.Context, id string) (*Run, error)
	// Save 以 expectedVersion 做 CAS 写入：存储中的版本必须等于 expectedVersion，
	// 不符时返回 ErrVersionConflict。版本号由聚合方法推进。
	Save(ctx context.Context, r *Run, expectedVersion int64) error
	// ClaimForResume 原子地把 waiting 状态、版本为 expectedVersion 的 Run 抢占为 running
	// 并返回抢占后的副本。只有一个调用者能成功，其余返回 ErrVersionConflict。
	ClaimForResume(ctx context.Context, id string, expectedVersion int64) (*Run, error)
}

// EventSink 保存带序号的运行事件，支持断线后按序号续读。
//
// 序号在同一 RunID 内从 1 开始单调递增、分配时无空洞。实现必须并发安全：子 Agent 与审批
// 决策会向根运行的事件流并发写入（可能来自其他进程）。读取者看到序号 n 时，n 之前的事件
// 必须都已可见，否则续读会漏事件。清理旧增量之后，读到的序号可以不连续。
//
// 可用 agenttest.EventSinkContract 校验以上约定。
type EventSink interface {
	// Append 写入事件并分配序号，返回写入后的事件（含 Seq）。
	Append(ctx context.Context, ev Event) (Event, error)
	// Read 不阻塞地返回 afterSeq 之后最多 limit 条事件（limit <= 0 表示不限）。
	Read(ctx context.Context, runID string, afterSeq uint64, limit int) ([]Event, error)
	// Wait 阻塞直到 runID 出现序号大于 afterSeq 的事件，或 ctx 结束。
	Wait(ctx context.Context, runID string, afterSeq uint64) error
}
