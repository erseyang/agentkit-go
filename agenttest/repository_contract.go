package agenttest

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"slices"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"go.qbxhub.com/agentkit-go/core/approval"
	"go.qbxhub.com/agentkit-go/core/conversation"
	"go.qbxhub.com/agentkit-go/core/run"
)

// 以下四个契约测试供 run.Repository、approval.Repository、conversation.SessionRepository
// 与 run.EventSink 的实现复用。每个契约都有一个可选的 Peer：连接到同一份数据的第二个实例
// （如另一个连接池），用于模拟另一个进程；为空时用同一个实例代替。
//
// 用例使用随机 ID，可以在已有数据的库上重复运行，不清理写入的数据。

var contractSeq atomic.Uint64

func contractID(name string) string {
	return fmt.Sprintf("contract-%s-%d-%d", name, time.Now().UnixNano(), contractSeq.Add(1))
}

func contractCtx(t *testing.T) context.Context {
	ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
	t.Cleanup(cancel)
	return ctx
}

func must(t *testing.T, err error) {
	t.Helper()
	if err != nil {
		t.Fatal(err)
	}
}

func wantErr(t *testing.T, what string, got, want error) {
	t.Helper()
	if !errors.Is(got, want) {
		t.Errorf("%s: err = %v, want %v", what, got, want)
	}
}

func sameJSON(t *testing.T, what string, got, want any) {
	t.Helper()
	g, err := json.Marshal(got)
	must(t, err)
	w, err := json.Marshal(want)
	must(t, err)
	if string(g) != string(w) {
		t.Errorf("%s:\ngot  %s\nwant %s", what, g, w)
	}
}

// race 让 n 个协程同时执行 f，返回成功次数；失败必须都是 conflict。
func race(t *testing.T, n int, conflict error, f func(i int) error) int {
	t.Helper()
	var wins atomic.Int64
	var wg sync.WaitGroup
	start := make(chan struct{})
	for i := range n {
		wg.Add(1)
		go func() {
			defer wg.Done()
			<-start
			switch err := f(i); {
			case err == nil:
				wins.Add(1)
			case !errors.Is(err, conflict):
				t.Errorf("concurrent call: %v", err)
			}
		}()
	}
	close(start)
	wg.Wait()
	return int(wins.Load())
}

// awkwardText 含有数据库与序列化容易处理错的内容。
const awkwardText = "引号'\" 反斜杠\\ 换行\n NUL\x00 表情😀 占位符 $1 ? {{prefix}}"

func contractTime() time.Time { return time.Now().UTC() }

// RunRepositoryContract 校验 run.Repository：副本语义、完整往返、乐观锁与恢复抢占。
// 实现了 run.LeaseRepository 时一并校验租约（此时 Peer 也须实现）。
type RunRepositoryContract struct {
	Repo run.Repository
	Peer run.Repository
}

// Run 执行契约测试。
func (c RunRepositoryContract) Run(t *testing.T) {
	if c.Peer == nil {
		c.Peer = c.Repo
	}
	newRun := func() *run.Run {
		id, now := contractID("run"), contractTime()
		return &run.Run{ID: id, RootID: id, AgentName: "a", Status: run.StatusRunning, Principal: []byte{0, 1, 0xff}, CreatedAt: now, UpdatedAt: now}
	}
	checkpoint := func() *run.Checkpoint {
		return &run.Checkpoint{
			Messages: []conversation.Message{
				conversation.NewText(conversation.RoleUser, awkwardText),
				{Role: conversation.RoleAssistant,
					ToolCalls: []conversation.ToolCall{
						{ID: "c1", Name: "f", Arguments: json.RawMessage(`{"b":1.0,"a":12345678901234567890}`)},
						{ID: "c2", Name: "f", Arguments: json.RawMessage(`{"broken`)},
					},
					ProviderMeta: map[string]json.RawMessage{"x.sig": json.RawMessage(`{"z":"1","a":"2"}`)}},
			},
			TurnStart: 1, SessionVersion: 7, Step: 3,
			Usage:      conversation.Usage{PromptTokens: 10, Estimated: true},
			ChildUsage: conversation.Usage{CompletionTokens: 5},
			BudgetUsed: run.Budget{MaxSteps: 3},
			Pending:    []run.PendingCall{{ToolCallID: "c1", ToolName: "f", ApprovalIDs: []string{"ap"}, ChildRunID: "child", Blocking: true}},
			Awaiting:   []string{"ap"}, Summary: "摘要", References: []run.RetrievedRef{{Index: 1}},
		}
	}

	t.Run("CreateGet", func(t *testing.T) {
		ctx, r := contractCtx(t), newRun()
		_, err := c.Repo.Get(ctx, r.ID)
		wantErr(t, "get missing", err, run.ErrNotFound)
		wantErr(t, "save missing", c.Repo.Save(ctx, r, 0), run.ErrNotFound)
		_, err = c.Repo.ClaimForResume(ctx, r.ID, 0)
		wantErr(t, "claim missing", err, run.ErrNotFound)

		must(t, c.Repo.Create(ctx, r))
		wantErr(t, "create twice", c.Peer.Create(ctx, r), run.ErrAlreadyExists)
		got, err := c.Peer.Get(ctx, r.ID)
		must(t, err)
		sameJSON(t, "created run", got, r)
		got.Status, got.Principal[0] = run.StatusFailed, 9
		again, err := c.Repo.Get(ctx, r.ID)
		must(t, err)
		sameJSON(t, "Get must return a copy", again, r)
	})

	t.Run("SaveCheckpoint", func(t *testing.T) {
		ctx, r := contractCtx(t), newRun()
		must(t, c.Repo.Create(ctx, r))
		must(t, r.Suspend(checkpoint(), contractTime()))
		must(t, c.Repo.Save(ctx, r, 0))
		got, err := c.Peer.Get(ctx, r.ID)
		must(t, err)
		sameJSON(t, "checkpoint must round-trip", got, r)
		if string(got.Checkpoint.Messages[1].ToolCalls[0].Arguments) != `{"b":1.0,"a":12345678901234567890}` {
			t.Errorf("arguments were rewritten: %s", got.Checkpoint.Messages[1].ToolCalls[0].Arguments)
		}
		wantErr(t, "stale save", c.Peer.Save(ctx, r, 0), run.ErrVersionConflict)

		claimed, err := c.Repo.ClaimForResume(ctx, r.ID, r.Version)
		must(t, err)
		claimed.Checkpoint = nil
		must(t, claimed.TransitionTo(run.StatusCompleted, contractTime()))
		must(t, c.Repo.Save(ctx, claimed, r.Version+1))
		if got, _ = c.Peer.Get(ctx, r.ID); got.Checkpoint != nil || got.Status != run.StatusCompleted {
			t.Errorf("completed run = %+v", got)
		}
	})

	t.Run("ConcurrentSave", func(t *testing.T) {
		ctx, r := contractCtx(t), newRun()
		must(t, c.Repo.Create(ctx, r))
		wins := race(t, 16, run.ErrVersionConflict, func(i int) error {
			mine := *r
			must(t, mine.TransitionTo(run.StatusPartiallyWaiting, contractTime()))
			return []run.Repository{c.Repo, c.Peer}[i%2].Save(ctx, &mine, 0)
		})
		if wins != 1 {
			t.Errorf("%d concurrent saves succeeded, want 1", wins)
		}
	})

	t.Run("ClaimForResume", func(t *testing.T) {
		ctx, r := contractCtx(t), newRun()
		must(t, c.Repo.Create(ctx, r))
		_, err := c.Repo.ClaimForResume(ctx, r.ID, 0)
		wantErr(t, "claim a running run", err, run.ErrVersionConflict)
		must(t, r.Suspend(checkpoint(), contractTime()))
		must(t, c.Repo.Save(ctx, r, 0))
		_, err = c.Repo.ClaimForResume(ctx, r.ID, 0)
		wantErr(t, "claim with a stale version", err, run.ErrVersionConflict)

		wins := race(t, 16, run.ErrVersionConflict, func(i int) error {
			got, err := []run.Repository{c.Repo, c.Peer}[i%2].ClaimForResume(ctx, r.ID, 1)
			if err == nil && (got.Status != run.StatusRunning || got.Version != 2 || got.Checkpoint == nil || got.Checkpoint.Step != 3) {
				t.Errorf("claimed = %+v", got)
			}
			return err
		})
		if wins != 1 {
			t.Errorf("%d claims succeeded, want 1", wins)
		}
		if got, _ := c.Repo.Get(ctx, r.ID); got.Status != run.StatusRunning || got.Version != 2 {
			t.Errorf("stored = %s v%d", got.Status, got.Version)
		}
	})

	if repo, ok := c.Repo.(run.LeaseRepository); ok {
		t.Run("Lease", func(t *testing.T) { leaseContract(t, repo, c.Peer.(run.LeaseRepository), newRun, checkpoint) })
	}
}

func leaseContract(t *testing.T, repo, peer run.LeaseRepository, newRun func() *run.Run, checkpoint func() *run.Checkpoint) {
	const long, short = time.Minute, 20 * time.Millisecond
	expired := func(t *testing.T, ctx context.Context, id string) bool {
		t.Helper()
		ids, err := peer.ExpiredLeases(ctx, 0)
		must(t, err)
		return slices.Contains(ids, id)
	}
	lapse := func() { time.Sleep(2 * short) }

	t.Run("RenewAndCancel", func(t *testing.T) {
		ctx, r := contractCtx(t), newRun()
		wantErr(t, "cancel missing", repo.RequestCancel(ctx, r.ID), run.ErrNotFound)
		l, err := repo.CreateWithLease(ctx, r, long)
		must(t, err)
		if l.RunID != r.ID || l.Token != 1 {
			t.Errorf("lease = %+v", l)
		}
		_, err = peer.CreateWithLease(ctx, r, long)
		wantErr(t, "create twice", err, run.ErrAlreadyExists)
		if requested, err := repo.RenewLease(ctx, l, long); err != nil || requested {
			t.Errorf("renew = %v, %v", requested, err)
		}
		must(t, peer.RequestCancel(ctx, r.ID))
		for range 2 { // 请求一直有效，直到重新抢占
			if requested, err := repo.RenewLease(ctx, l, long); err != nil || !requested {
				t.Errorf("renew after cancel = %v, %v", requested, err)
			}
		}
		_, err = repo.RenewLease(ctx, run.Lease{RunID: r.ID, Token: l.Token + 1}, long)
		wantErr(t, "renew with a wrong token", err, run.ErrLeaseLost)

		// 续租与取消不改变聚合：执行方仍能以原版本保存。
		must(t, r.Suspend(checkpoint(), contractTime()))
		must(t, repo.Save(ctx, r, 0))
		if requested, err := repo.RenewLease(ctx, l, long); err != nil || !requested {
			t.Errorf("Save must keep the lease: %v, %v", requested, err)
		}
		wantErr(t, "cancel a waiting run", peer.RequestCancel(ctx, r.ID), run.ErrVersionConflict)

		_, _, err = repo.ClaimForResumeWithLease(ctx, r.ID, 0, long)
		wantErr(t, "claim with a stale version", err, run.ErrVersionConflict)
		var tokens atomic.Int64
		wins := race(t, 8, run.ErrVersionConflict, func(i int) error {
			got, l, err := []run.LeaseRepository{repo, peer}[i%2].ClaimForResumeWithLease(ctx, r.ID, 1, long)
			if err == nil {
				tokens.Store(l.Token)
				if got.Status != run.StatusRunning || got.Version != 2 || got.Checkpoint == nil {
					t.Errorf("claimed = %+v", got)
				}
			}
			return err
		})
		if wins != 1 || tokens.Load() != 2 {
			t.Errorf("%d claims, token %d", wins, tokens.Load())
		}
		_, err = repo.RenewLease(ctx, l, long)
		wantErr(t, "renew after another claim", err, run.ErrLeaseLost)
		if requested, err := peer.RenewLease(ctx, run.Lease{RunID: r.ID, Token: 2}, long); err != nil || requested {
			t.Errorf("claim must clear the cancel request: %v, %v", requested, err)
		}
	})

	t.Run("TakeOver", func(t *testing.T) {
		ctx, r := contractCtx(t), newRun()
		l, err := repo.CreateWithLease(ctx, r, long)
		must(t, err)
		_, _, err = peer.TakeOverLease(ctx, r.ID, long)
		wantErr(t, "take over a live lease", err, run.ErrLeaseLost)
		_, _, err = peer.TakeOverLease(ctx, contractID("none"), long)
		wantErr(t, "take over a missing run", err, run.ErrLeaseLost)
		_, err = repo.RenewLease(ctx, l, short)
		must(t, err)
		lapse()
		if !expired(t, ctx, r.ID) {
			t.Fatal("expired lease is not listed")
		}
		_, err = repo.RenewLease(ctx, l, short) // 尚未被接管，可以续上
		must(t, err)
		lapse()

		var token atomic.Int64
		wins := race(t, 8, run.ErrLeaseLost, func(i int) error {
			got, l, err := []run.LeaseRepository{repo, peer}[i%2].TakeOverLease(ctx, r.ID, long)
			if err == nil {
				token.Store(l.Token)
				if got.Version != 1 || got.Status != run.StatusRunning {
					t.Errorf("taken over = %+v", got)
				}
			}
			return err
		})
		if wins != 1 || token.Load() != 2 || expired(t, ctx, r.ID) {
			t.Errorf("%d take-overs, token %d", wins, token.Load())
		}
		_, err = repo.RenewLease(ctx, l, long)
		wantErr(t, "old holder renews", err, run.ErrLeaseLost)
		old := *r
		must(t, old.TransitionTo(run.StatusCompleted, contractTime()))
		wantErr(t, "old holder saves", repo.Save(ctx, &old, 0), run.ErrVersionConflict)
		got, err := repo.Get(ctx, r.ID)
		must(t, err)
		must(t, got.TransitionTo(run.StatusFailed, contractTime()))
		must(t, peer.Save(ctx, got, 1))
	})

	t.Run("OnlyExecutingRunsExpire", func(t *testing.T) {
		ctx := contractCtx(t)
		plain := newRun()
		must(t, repo.Create(ctx, plain))
		wantErr(t, "cancel without a lease", repo.RequestCancel(ctx, plain.ID), run.ErrLeaseLost)
		waiting, partial := newRun(), newRun()
		for _, r := range []*run.Run{waiting, partial} {
			_, err := repo.CreateWithLease(ctx, r, short)
			must(t, err)
		}
		must(t, waiting.Suspend(checkpoint(), contractTime()))
		must(t, repo.Save(ctx, waiting, 0))
		must(t, partial.TransitionTo(run.StatusPartiallyWaiting, contractTime()))
		must(t, repo.Save(ctx, partial, 0))
		lapse()
		if expired(t, ctx, plain.ID) || expired(t, ctx, waiting.ID) || !expired(t, ctx, partial.ID) {
			t.Error("only executing runs with a lease can expire")
		}
		_, _, err := repo.TakeOverLease(ctx, waiting.ID, long)
		wantErr(t, "take over a waiting run", err, run.ErrLeaseLost)
		if ids, err := repo.ExpiredLeases(ctx, 1); err != nil || len(ids) != 1 {
			t.Errorf("limit 1: %v, %v", ids, err)
		}
		got, _, err := repo.TakeOverLease(ctx, partial.ID, long)
		must(t, err)
		must(t, got.TransitionTo(run.StatusFailed, contractTime()))
		must(t, repo.Save(ctx, got, got.Version-1))
	})

	t.Run("ListByRoot", func(t *testing.T) {
		ctx, root, child := contractCtx(t), newRun(), newRun()
		child.RootID, child.ParentID, child.CreatedAt = root.ID, root.ID, root.CreatedAt.Add(time.Second)
		must(t, repo.Create(ctx, child))
		must(t, repo.Create(ctx, root))
		got, err := peer.ListByRoot(ctx, root.ID)
		must(t, err)
		sameJSON(t, "runs of the tree", got, []*run.Run{root, child})
	})
}

// ApprovalRepositoryContract 校验 approval.Repository：完整往返、按运行列出与乐观锁。
type ApprovalRepositoryContract struct {
	Repo approval.Repository
	Peer approval.Repository
}

// Run 执行契约测试。
func (c ApprovalRepositoryContract) Run(t *testing.T) {
	if c.Peer == nil {
		c.Peer = c.Repo
	}
	newApproval := func(runID, root string, at time.Time) *approval.Approval {
		return &approval.Approval{
			ID: contractID("ap"), RunID: runID, RootRunID: root, Agent: "a", ToolCallID: "c", ToolName: "refund",
			Mode: approval.ModeSync, Status: approval.StatusPending, Args: json.RawMessage(`{"b":1.0,"a":2}`),
			Schema: json.RawMessage(`{"type":"object"}`), Reason: awkwardText, TriggerChain: []string{"main", "a"},
			Preview:   &approval.Preview{Summary: "s", Rows: [][]string{{"1", "2"}}},
			CreatedAt: at, ExpiresAt: at.Add(time.Hour),
		}
	}

	t.Run("Lifecycle", func(t *testing.T) {
		ctx := contractCtx(t)
		a := newApproval(contractID("run"), "", contractTime())
		_, err := c.Repo.Get(ctx, a.ID)
		wantErr(t, "get missing", err, approval.ErrNotFound)
		wantErr(t, "save missing", c.Repo.Save(ctx, a, 0), approval.ErrNotFound)
		must(t, c.Repo.Create(ctx, a))
		wantErr(t, "create twice", c.Peer.Create(ctx, a), approval.ErrAlreadyExists)
		got, err := c.Peer.Get(ctx, a.ID)
		must(t, err)
		sameJSON(t, "created approval", got, a)

		must(t, got.Decide(approval.Decision{Approve: true, Approver: "boss", Comment: "ok", ModifiedArgs: json.RawMessage(`{"a":1}`)}, contractTime()))
		must(t, c.Peer.Save(ctx, got, 0))
		wantErr(t, "stale save", c.Repo.Save(ctx, got, 0), approval.ErrVersionConflict)
		must(t, got.RecordResult(awkwardText, true, contractTime()))
		must(t, c.Repo.Save(ctx, got, 1))
		stored, err := c.Peer.Get(ctx, a.ID)
		must(t, err)
		sameJSON(t, "executed approval", stored, got)
	})

	t.Run("ListByRun", func(t *testing.T) {
		ctx, now := contractCtx(t), contractTime()
		root, child := contractID("root"), contractID("child")
		second := newApproval(child, root, now.Add(time.Nanosecond))
		first := newApproval(root, root, now)
		other := newApproval(contractID("other"), contractID("other"), now)
		for _, a := range []*approval.Approval{second, first, other} {
			must(t, c.Repo.Create(ctx, a))
		}
		list, err := c.Peer.ListByRun(ctx, root)
		must(t, err)
		sameJSON(t, "approvals of the root run, by creation time", list, []*approval.Approval{first, second})
		list, err = c.Repo.ListByRun(ctx, child)
		must(t, err)
		sameJSON(t, "approvals of the child run", list, []*approval.Approval{second})
		if list, err = c.Repo.ListByRun(ctx, contractID("none")); err != nil || len(list) != 0 {
			t.Errorf("unknown run: %v, %v", list, err)
		}
	})

	t.Run("ConcurrentDecide", func(t *testing.T) {
		ctx := contractCtx(t)
		a := newApproval(contractID("run"), "", contractTime())
		must(t, c.Repo.Create(ctx, a))
		wins := race(t, 16, approval.ErrVersionConflict, func(i int) error {
			mine := *a
			must(t, mine.Decide(approval.Decision{Approve: i%2 == 0, Approver: fmt.Sprint(i)}, contractTime()))
			return []approval.Repository{c.Repo, c.Peer}[i%2].Save(ctx, &mine, 0)
		})
		if wins != 1 {
			t.Errorf("%d concurrent decisions succeeded, want 1", wins)
		}
	})
}

// SessionRepositoryContract 校验 conversation.SessionRepository：轮次追加、摘要与挂起标记、
// 乐观锁。轮次只追加不覆写，实现可以只写入新增的轮次。
type SessionRepositoryContract struct {
	Repo conversation.SessionRepository
	Peer conversation.SessionRepository
}

// Run 执行契约测试。
func (c SessionRepositoryContract) Run(t *testing.T) {
	if c.Peer == nil {
		c.Peer = c.Repo
	}
	turn := func(i int) conversation.Turn {
		return conversation.Turn{RunID: fmt.Sprint("r", i), Usage: conversation.Usage{PromptTokens: i},
			Messages: []conversation.Message{
				conversation.NewText(conversation.RoleUser, fmt.Sprint(awkwardText, i)),
				{Role: conversation.RoleAssistant, Parts: []conversation.ContentPart{conversation.TextPart("ok"), {Type: conversation.PartImage, Data: []byte{0, 0xff}, MIMEType: "image/png"}}},
			}}
	}
	load := func(t *testing.T, ctx context.Context, repo conversation.SessionRepository, id string) *conversation.Session {
		t.Helper()
		s, err := repo.Get(ctx, id)
		must(t, err)
		return s
	}

	t.Run("AppendTurns", func(t *testing.T) {
		ctx, id := contractCtx(t), contractID("session")
		_, err := c.Repo.Get(ctx, id)
		wantErr(t, "get missing", err, conversation.ErrSessionNotFound)
		wantErr(t, "save missing", c.Repo.Save(ctx, &conversation.Session{ID: id}, 0), conversation.ErrSessionNotFound)
		must(t, c.Repo.Create(ctx, &conversation.Session{ID: id}))
		wantErr(t, "create twice", c.Peer.Create(ctx, &conversation.Session{ID: id}), conversation.ErrSessionExists)

		var want *conversation.Session
		for i := range 12 { // 超过 10 轮，确保按数值而非字典序排序
			repo := []conversation.SessionRepository{c.Repo, c.Peer}[i%2]
			want = load(t, ctx, repo, id)
			prev := want.Version
			must(t, want.AppendTurn(prev, turn(i)))
			if i == 5 {
				want.AdvanceSummary(3, awkwardText)
			}
			must(t, repo.Save(ctx, want, prev))
		}
		got := load(t, ctx, c.Peer, id)
		sameJSON(t, "session", got, want)
		if len(got.Turns) != 12 || got.SummaryCursor != 3 {
			t.Errorf("turns = %d, cursor = %d", len(got.Turns), got.SummaryCursor)
		}

		// 不追加轮次的保存（挂起标记）不影响已有轮次。
		prev := got.Version
		must(t, got.MarkWaiting(prev, "r12"))
		must(t, c.Repo.Save(ctx, got, prev))
		sameJSON(t, "waiting session", load(t, ctx, c.Peer, id), got)
		wantErr(t, "stale save", c.Repo.Save(ctx, got, prev), conversation.ErrVersionConflict)

		got.Turns[0].Messages = nil
		if s := load(t, ctx, c.Repo, id); len(s.Turns[0].Messages) != 2 {
			t.Error("Get must return a copy")
		}
	})

	t.Run("CreateWithTurns", func(t *testing.T) {
		ctx, s := contractCtx(t), &conversation.Session{ID: contractID("session")}
		for i := range 3 {
			must(t, s.AppendTurn(s.Version, turn(i)))
		}
		must(t, c.Repo.Create(ctx, s))
		sameJSON(t, "imported session", load(t, ctx, c.Peer, s.ID), s)
	})

	t.Run("ConcurrentAppend", func(t *testing.T) {
		ctx, id := contractCtx(t), contractID("session")
		must(t, c.Repo.Create(ctx, &conversation.Session{ID: id}))
		wins := race(t, 16, conversation.ErrVersionConflict, func(i int) error {
			s := &conversation.Session{ID: id}
			must(t, s.AppendTurn(0, turn(i)))
			return []conversation.SessionRepository{c.Repo, c.Peer}[i%2].Save(ctx, s, 0)
		})
		if s := load(t, ctx, c.Repo, id); wins != 1 || len(s.Turns) != 1 || s.Version != 1 {
			t.Errorf("%d saves succeeded, %d turns, version %d; want 1 each", wins, len(s.Turns), s.Version)
		}
	})
}

// EventSinkContract 校验 run.EventSink：序号连续、并发写入、续读与等待唤醒。
// 实现了 run.FencedEventSink 时一并校验拒绝旧令牌（此时 Peer 也须实现）。
type EventSinkContract struct {
	Sink run.EventSink
	Peer run.EventSink
	// WakeWithin 是 Sink 写入后，在 Peer 上等待的读取者应被唤醒的时限（含轮询间隔），默认 5 秒。
	WakeWithin time.Duration
}

// Run 执行契约测试。
func (c EventSinkContract) Run(t *testing.T) {
	if c.Peer == nil {
		c.Peer = c.Sink
	}
	if c.WakeWithin <= 0 {
		c.WakeWithin = 5 * time.Second
	}

	t.Run("AppendRead", func(t *testing.T) {
		ctx, id := contractCtx(t), contractID("events")
		if evs, err := c.Sink.Read(ctx, id, 0, 0); err != nil || len(evs) != 0 {
			t.Fatalf("unknown run: %v, %v", evs, err)
		}
		var want []run.Event
		for i, ev := range []run.Event{
			{Type: run.EventRunStarted},
			{Type: run.EventTextDelta, Delta: awkwardText, Step: 1},
			{Type: run.EventModelCall, ModelCall: &run.ModelCall{Purpose: run.PurposeInference, Usage: conversation.Usage{PromptTokens: 3}}},
			{Type: run.EventToolCall, ToolCall: &conversation.ToolCall{ID: "c", Name: "f", Arguments: json.RawMessage(`{"broken`)}},
			{Type: run.EventRunWaiting, ApprovalIDs: []string{"ap"}, Usage: &conversation.Usage{PromptTokens: 3}},
		} {
			ev.RunID, ev.Agent, ev.Time = id, "a", contractTime()
			got, err := c.Sink.Append(ctx, ev)
			must(t, err)
			if got.Seq != uint64(i+1) {
				t.Fatalf("event %d has seq %d", i, got.Seq)
			}
			ev.Seq = got.Seq
			sameJSON(t, "returned event", got, ev)
			want = append(want, ev)
		}
		evs, err := c.Peer.Read(ctx, id, 0, 0)
		must(t, err)
		sameJSON(t, "all events", evs, want)
		evs, err = c.Peer.Read(ctx, id, 1, 2)
		must(t, err)
		sameJSON(t, "events after 1, limit 2", evs, want[1:3])
		if evs, err = c.Peer.Read(ctx, id, 5, 0); err != nil || len(evs) != 0 {
			t.Errorf("read past the end: %v, %v", evs, err)
		}
	})

	// 多个写入者并发追加，同时另一个实例边写边续读：序号连续，且不漏、不重、不乱序。
	t.Run("ConcurrentAppend", func(t *testing.T) {
		const writers, each = 8, 25
		ctx, id := contractCtx(t), contractID("events")
		var wg sync.WaitGroup
		var seen sync.Map
		for w := range writers {
			wg.Add(1)
			go func() {
				defer wg.Done()
				sink := []run.EventSink{c.Sink, c.Peer}[w%2]
				var last uint64
				for i := range each {
					ev, err := sink.Append(ctx, run.Event{RunID: id, Type: run.EventStepCompleted, Agent: fmt.Sprint(w), Step: i})
					if err != nil {
						t.Errorf("append: %v", err)
						return
					}
					if _, dup := seen.LoadOrStore(ev.Seq, true); dup || ev.Seq <= last {
						t.Errorf("seq %d is duplicated or not increasing (last %d)", ev.Seq, last)
					}
					last = ev.Seq
				}
			}()
		}
		var last uint64
		next := map[string]int{}
		for last < writers*each && !t.Failed() {
			if err := c.Peer.Wait(ctx, id, last); err != nil {
				t.Errorf("wait after %d: %v", last, err)
				break
			}
			evs, err := c.Peer.Read(ctx, id, last, 7)
			if err != nil {
				t.Error(err)
				break
			}
			for _, ev := range evs {
				if ev.Seq != last+1 || ev.Step != next[ev.Agent] {
					t.Errorf("read seq %d after %d, writer %s step %d", ev.Seq, last, ev.Agent, ev.Step)
				}
				last = ev.Seq
				next[ev.Agent]++
			}
		}
		wg.Wait()
	})

	if sink, ok := c.Sink.(run.FencedEventSink); ok {
		peer := c.Peer.(run.FencedEventSink)
		t.Run("Fence", func(t *testing.T) {
			ctx, id := contractCtx(t), contractID("events")
			ev := run.Event{RunID: id, Type: run.EventStepCompleted}
			for i, tt := range []struct {
				sink  run.FencedEventSink
				token int64
				ok    bool
			}{{sink, 1, true}, {sink, 1, true}, {peer, 2, true}, {sink, 1, false}, {sink, 0, true}, {sink, 1, false}, {sink, 2, true}} {
				var err error
				if tt.token == 0 { // 不带令牌的写入始终允许，也不影响已有的令牌
					_, err = tt.sink.Append(ctx, ev)
				} else {
					_, err = tt.sink.AppendFenced(ctx, ev, tt.token)
				}
				if tt.ok {
					must(t, err)
				} else {
					wantErr(t, fmt.Sprintf("write %d with token %d", i, tt.token), err, run.ErrLeaseLost)
				}
			}
			evs, err := peer.Read(ctx, id, 0, 0)
			must(t, err)
			if len(evs) != 5 || evs[4].Seq != 5 {
				t.Errorf("rejected writes must not use a sequence number: %+v", evs)
			}
		})
	}

	t.Run("Wait", func(t *testing.T) {
		ctx, id := contractCtx(t), contractID("events")
		wctx, cancel := context.WithTimeout(ctx, 30*time.Millisecond)
		defer cancel()
		wantErr(t, "wait without events", c.Sink.Wait(wctx, id, 0), context.DeadlineExceeded)

		for _, tt := range []struct {
			name   string
			reader run.EventSink
		}{{"same instance", c.Sink}, {"other instance", c.Peer}} {
			before, err := c.Sink.Append(ctx, run.Event{RunID: id, Type: run.EventRunStarted})
			must(t, err)
			must(t, tt.reader.Wait(ctx, id, before.Seq-1)) // 已有更新的事件：立即返回
			const waiters = 3
			done := make(chan error, waiters)
			for range waiters {
				go func() { done <- tt.reader.Wait(ctx, id, before.Seq) }()
			}
			time.Sleep(20 * time.Millisecond)
			_, err = c.Sink.Append(ctx, run.Event{RunID: contractID("unrelated"), Type: run.EventRunStarted})
			must(t, err)
			select {
			case err := <-done:
				t.Errorf("%s: woke up without a new event (err %v)", tt.name, err)
				done <- err
			case <-time.After(20 * time.Millisecond):
			}
			_, err = c.Sink.Append(ctx, run.Event{RunID: id, Type: run.EventRunStarted})
			must(t, err)
			timeout := time.After(c.WakeWithin)
			for range waiters {
				select {
				case err := <-done:
					must(t, err)
				case <-timeout:
					t.Fatalf("%s: not woken within %s", tt.name, c.WakeWithin)
				}
			}
		}
	})
}
