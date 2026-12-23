package sqlstore

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"path/filepath"
	"reflect"
	"strings"
	"sync"
	"testing"
	"time"

	_ "modernc.org/sqlite"

	agentkit "go.qbxhub.com/agentkit-go"
	"go.qbxhub.com/agentkit-go/agenttest"
	"go.qbxhub.com/agentkit-go/core/conversation"
	"go.qbxhub.com/agentkit-go/core/run"
)

const testPoll = 20 * time.Millisecond

// opener 打开指向同一数据库的一个新连接池，模拟另一个进程；关闭由测试清理。
type opener func(t testing.TB) (*Store, *sql.DB)

func migrate(t testing.TB, db *sql.DB, d Dialect, prefix string) {
	t.Helper()
	ms, err := Migrations(d, prefix)
	if err != nil {
		t.Fatal(err)
	}
	for _, m := range ms {
		for _, stmt := range m.Statements {
			if _, err := db.Exec(stmt); err != nil {
				t.Fatalf("%s: %v", stmt, err)
			}
		}
	}
}

func openSQLite(t testing.TB, dsnOptions string) opener {
	path := filepath.Join(t.TempDir(), "agentkit.db")
	open := func(t testing.TB) (*Store, *sql.DB) {
		db, err := sql.Open("sqlite", "file:"+path+dsnOptions)
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { db.Close() })
		s, err := New(db, Config{Dialect: SQLite, PollInterval: testPoll})
		if err != nil {
			t.Fatal(err)
		}
		return s, db
	}
	_, db := open(t)
	migrate(t, db, SQLite, "")
	return open
}

func TestSQLite(t *testing.T) {
	t.Run("WAL", func(t *testing.T) { testStore(t, openSQLite(t, "?_pragma=journal_mode(WAL)")) })
	t.Run("DefaultJournal", func(t *testing.T) {
		if testing.Short() {
			t.Skip()
		}
		testStore(t, openSQLite(t, "?_pragma=busy_timeout(10000)"))
	})
}

// testStore 是两种方言共用的全部用例。
func testStore(t *testing.T, open opener) {
	a, _ := open(t)
	b, _ := open(t)
	t.Run("Runs", agenttest.RunRepositoryContract{Repo: a.Stores.Runs, Peer: b.Stores.Runs}.Run)
	t.Run("Approvals", agenttest.ApprovalRepositoryContract{Repo: a.Stores.Approvals, Peer: b.Stores.Approvals}.Run)
	t.Run("Sessions", agenttest.SessionRepositoryContract{Repo: a.Stores.Sessions, Peer: b.Stores.Sessions}.Run)
	t.Run("Events", agenttest.EventSinkContract{Sink: a.Stores.Events, Peer: b.Stores.Events, WakeWithin: 2 * time.Second}.Run)
	t.Run("SaveAppendsOnlyNewTurns", func(t *testing.T) { testAppendOnly(t, open) })
	t.Run("RollbackLeavesNoGap", func(t *testing.T) { testNoGap(t, open) })
	t.Run("PruneDeltas", func(t *testing.T) { testPrune(t, open) })
	t.Run("WakeLatency", func(t *testing.T) { testWake(t, open) })
	t.Run("ResumeAfterRestart", func(t *testing.T) { testRestart(t, open) })
	t.Run("Lease", func(t *testing.T) { testLease(t, open) })
	t.Run("FollowFromOtherProcess", func(t *testing.T) { testFollow(t, open) })
}

func testAppendOnly(t *testing.T, open opener) {
	ctx := context.Background()
	s, db := open(t)
	id := fmt.Sprint("append-only-", time.Now().UnixNano())
	turn := conversation.Turn{Messages: []conversation.Message{conversation.NewText(conversation.RoleUser, "x")}}
	v := &conversation.Session{ID: id}
	for range 3 {
		_ = v.AppendTurn(v.Version, turn)
	}
	if err := s.Stores.Sessions.Create(ctx, v); err != nil {
		t.Fatal(err)
	}
	// 给旧轮次做标记：若保存时重写了整个会话，标记会丢失。
	if _, err := db.Exec(s.q(`UPDATE {{prefix}}session_turns SET run_id = 'marker' WHERE session_id = ?`), id); err != nil {
		t.Fatal(err)
	}
	_ = v.AppendTurn(v.Version, turn)
	if err := s.Stores.Sessions.Save(ctx, v, v.Version-1); err != nil {
		t.Fatal(err)
	}
	var marked, all int
	if err := db.QueryRow(s.q(`SELECT COUNT(CASE WHEN run_id = 'marker' THEN 1 END), COUNT(*) FROM {{prefix}}session_turns WHERE session_id = ?`), id).Scan(&marked, &all); err != nil {
		t.Fatal(err)
	}
	if marked != 3 || all != 4 {
		t.Errorf("%d of %d turns untouched, want 3 of 4", marked, all)
	}
	// 丢失轮次的保存被拒绝，且不留下部分写入。
	bad := *v
	bad.Turns, bad.Version = v.Turns[:1], v.Version+1
	if err := s.Stores.Sessions.Save(ctx, &bad, v.Version); err == nil {
		t.Error("saving fewer turns must fail")
	}
	if got, err := s.Stores.Sessions.Get(ctx, id); err != nil || got.Version != v.Version || len(got.Turns) != 4 {
		t.Errorf("after rejected save: %+v, %v", got, err)
	}
}

// 事件写入失败时序号一并回滚。
func testNoGap(t *testing.T, open opener) {
	ctx := context.Background()
	s, db := open(t)
	id := fmt.Sprint("gap-", time.Now().UnixNano())
	add := func() (run.Event, error) {
		return s.Stores.Events.Append(ctx, run.Event{RunID: id, Type: run.EventStepCompleted})
	}
	if _, err := add(); err != nil {
		t.Fatal(err)
	}
	// 占住序号 2，使下一次写入在分配序号之后失败。
	if _, err := db.Exec(s.q(`INSERT INTO {{prefix}}events (run_id, seq, type, data, created_at) VALUES (?, 2, 'x', '{}', 0)`), id); err != nil {
		t.Fatal(err)
	}
	if _, err := add(); err == nil {
		t.Fatal("append must fail")
	}
	if _, err := db.Exec(s.q(`DELETE FROM {{prefix}}events WHERE run_id = ? AND seq = 2`), id); err != nil {
		t.Fatal(err)
	}
	if ev, err := add(); err != nil || ev.Seq != 2 {
		t.Errorf("seq after a failed append = %d, %v; want 2", ev.Seq, err)
	}
}

func testPrune(t *testing.T, open opener) {
	ctx := context.Background()
	s, _ := open(t)
	sink := s.Stores.Events
	base := fmt.Sprint("prune-", time.Now().UnixNano())
	write := func(id string, deltas int, final run.EventType) {
		t.Helper()
		evs := []run.Event{{Type: run.EventRunStarted}}
		for i := range deltas {
			evs = append(evs, run.Event{Type: []run.EventType{run.EventTextDelta, run.EventReasoningDelta}[i%2], Delta: "x"})
		}
		for _, ev := range append(evs, run.Event{Type: final}) {
			ev.RunID = id
			if _, err := sink.Append(ctx, ev); err != nil {
				t.Fatal(err)
			}
		}
	}
	done, waiting, active, late := base+"-done", base+"-waiting", base+"-active", base+"-late"
	write(done, 5, run.EventRunCompleted)
	// 运行结束后仍可能写入审批结果，不影响“已结束”的判断。
	if _, err := sink.Append(ctx, run.Event{RunID: done, Type: run.EventApprovalDecided}); err != nil {
		t.Fatal(err)
	}
	write(waiting, 5, run.EventRunWaiting)
	write(active, 5, run.EventStepCompleted)
	time.Sleep(2 * time.Millisecond)
	cutoff := time.Now()
	time.Sleep(2 * time.Millisecond)
	write(late, 5, run.EventRunFailed)

	n, err := s.PruneDeltas(ctx, cutoff)
	if err != nil || n != 5 {
		t.Fatalf("pruned %d, %v; want 5", n, err)
	}
	evs, _ := sink.Read(ctx, done, 0, 0)
	if len(evs) != 3 || evs[0].Seq != 1 || evs[1].Seq != 7 || evs[1].Type != run.EventRunCompleted || evs[2].Seq != 8 {
		t.Errorf("remaining = %+v", evs)
	}
	for _, id := range []string{waiting, active, late} {
		if evs, _ := sink.Read(ctx, id, 0, 0); len(evs) != 7 {
			t.Errorf("%s has %d events, want 7", id, len(evs))
		}
	}
	if n, err := s.PruneDeltas(ctx, cutoff); err != nil || n != 0 {
		t.Errorf("second prune: %d, %v", n, err)
	}
	if ev, err := sink.Append(ctx, run.Event{RunID: done, Type: run.EventToolResult}); err != nil || ev.Seq != 9 {
		t.Errorf("seq after prune = %d, %v", ev.Seq, err)
	}
}

// 同一 Store 的写入立即唤醒，不等轮询。
func testWake(t *testing.T, open opener) {
	_, db := open(t)
	s, err := New(db, Config{Dialect: mustDialect(t, open), PollInterval: time.Hour, TablePrefix: prefixOf(t, open)})
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	id := fmt.Sprint("wake-", time.Now().UnixNano())
	done := make(chan error, 1)
	go func() { done <- s.Stores.Events.Wait(ctx, id, 0) }()
	time.Sleep(20 * time.Millisecond)
	if _, err := s.Stores.Events.Append(ctx, run.Event{RunID: id, Type: run.EventRunStarted}); err != nil {
		t.Fatal(err)
	}
	if err := <-done; err != nil {
		t.Errorf("wait: %v", err)
	}
	if len(s.hub.runs) != 0 {
		t.Errorf("%d topics leaked", len(s.hub.runs))
	}
}

func mustDialect(t *testing.T, open opener) Dialect { s, _ := open(t); return s.dialect }
func prefixOf(t *testing.T, open opener) string     { s, _ := open(t); return s.prefix }

// ---- 与 Agent 一起使用 ----

type order struct {
	ID string `json:"id"`
}

type syncApproval struct{}

func (syncApproval) CanUse(context.Context, agentkit.Principal, agentkit.ToolSpec, agentkit.ActionKind) bool {
	return true
}

func (syncApproval) Evaluate(_ context.Context, _ agentkit.Principal, call agentkit.ToolCall, _ agentkit.ActionKind) (agentkit.Verdict, error) {
	if call.Name == "refund" {
		return agentkit.Verdict{Kind: agentkit.VerdictRequireApproval, Mode: agentkit.ApprovalSync}, nil
	}
	return agentkit.Verdict{Kind: agentkit.VerdictAllow}, nil
}

// newAgent 构造“主控 → 退款子 Agent（需审批）”，模拟每个进程各自创建的 Agent。
func newAgent(t *testing.T, s *Store, mainLLM, childLLM *agenttest.MockScriptedLLM, refunded *[]string, opts ...agentkit.Option) *agentkit.Agent {
	t.Helper()
	refund := agentkit.NewTool("refund", "退款", func(ctx context.Context, in order) (string, error) {
		p, _ := agentkit.PrincipalFrom(ctx)
		*refunded = append(*refunded, in.ID+" by "+p.Subject)
		return "ok", nil
	}, agentkit.WithActionKind(agentkit.ActionWrite), agentkit.BlockOnApproval())
	child, err := agentkit.New("finance", agentkit.WithLLM(childLLM), agentkit.WithTools(refund), agentkit.WithPolicy(syncApproval{}))
	if err != nil {
		t.Fatal(err)
	}
	ag, err := agentkit.New("main", append([]agentkit.Option{agentkit.WithLLM(mainLLM), agentkit.WithStores(s.Stores),
		agentkit.WithTools(agentkit.AsSubAgentTool(child, "财务"))}, opts...)...)
	if err != nil {
		t.Fatal(err)
	}
	return ag
}

func usage(n int) agentkit.Usage { return agentkit.Usage{PromptTokens: n, CompletionTokens: 1} }

func reply(n int, r agenttest.Reply) agenttest.Reply { r.Usage = usage(n); return r }

func testRestart(t *testing.T, open opener) {
	ctx := context.Background()
	session := fmt.Sprint("restart-", time.Now().UnixNano())
	var refunded []string

	first, db1 := open(t)
	ag1 := newAgent(t, first,
		agenttest.NewMockScriptedLLM(
			reply(100, agenttest.ToolReply(agenttest.Call("m1", "finance", map[string]string{"task": "退款 SO-1"}))),
			reply(200, agenttest.TextReply("等待审批"))),
		agenttest.NewMockScriptedLLM(reply(10, agenttest.ToolReply(agenttest.Call("f1", "refund", order{"SO-1"})))), &refunded)
	res, err := ag1.Run(ctx, agentkit.RunRequest{SessionID: session, Input: "退款", Principal: agentkit.Principal{Subject: "alice"}})
	if err != nil || res.Status != agentkit.RunWaiting || len(res.ApprovalIDs) != 1 {
		t.Fatalf("res = %+v, err = %v", res, err)
	}
	if err := db1.Close(); err != nil { // 进程退出
		t.Fatal(err)
	}

	second, _ := open(t)
	ag2 := newAgent(t, second,
		agenttest.NewMockScriptedLLM(reply(300, agenttest.TextReply("全部完成"))),
		agenttest.NewMockScriptedLLM(reply(20, agenttest.TextReply("已退款"))), &refunded)
	if _, err := ag2.Run(ctx, agentkit.RunRequest{SessionID: session, Input: "x"}); !errors.Is(err, agentkit.ErrSessionWaiting) {
		t.Errorf("session must still be waiting: %v", err)
	}
	if _, err := ag2.Decide(ctx, res.ApprovalIDs[0], agentkit.Decision{Approve: true, Approver: "boss"}); err != nil {
		t.Fatal(err)
	}
	// 两个进程同时恢复，只有一个成功。
	third, _ := open(t)
	ag3 := newAgent(t, third, agenttest.NewMockScriptedLLM(reply(300, agenttest.TextReply("全部完成"))),
		agenttest.NewMockScriptedLLM(reply(20, agenttest.TextReply("已退款"))), &refunded)
	var wg sync.WaitGroup
	var done []*agentkit.Result
	var errs []error
	var mu sync.Mutex
	for _, ag := range []*agentkit.Agent{ag2, ag3} {
		wg.Add(1)
		go func() {
			defer wg.Done()
			r, err := ag.ResumeRun(ctx, res.RunID)
			mu.Lock()
			defer mu.Unlock()
			if err != nil {
				errs = append(errs, err)
			} else {
				done = append(done, r)
			}
		}()
	}
	wg.Wait()
	if len(done) != 1 || len(errs) != 1 || !errors.Is(errs[0], agentkit.ErrResumeConflict) && !errors.Is(errs[0], agentkit.ErrRunNotWaiting) {
		t.Fatalf("resumed %d times, errors %v", len(done), errs)
	}
	if done[0].Text() != "全部完成" || !reflect.DeepEqual(refunded, []string{"SO-1 by alice"}) {
		t.Errorf("text = %q, refunded = %v", done[0].Text(), refunded)
	}
	if want := usage(600); done[0].Usage.PromptTokens != want.PromptTokens || done[0].TotalUsage.PromptTokens != 630 {
		t.Errorf("usage = %+v / %+v", done[0].Usage, done[0].TotalUsage)
	}
	s, err := second.Stores.Sessions.Get(ctx, session)
	if err != nil || len(s.Turns) != 1 || s.WaitingRunID != "" {
		t.Errorf("session = %+v, %v", s, err)
	}
	evs, _ := second.Stores.Events.Read(ctx, res.RunID, 0, 0)
	for i, ev := range evs {
		if ev.Seq != uint64(i+1) {
			t.Fatalf("event %d has seq %d", i, ev.Seq)
		}
	}
}

// 一个进程执行，另一个进程断线续读；开启增量合并时内容不变、条数减少。
func testFollow(t *testing.T, open opener) {
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	var chunks []string
	for i := range 200 {
		chunks = append(chunks, fmt.Sprint(i, ","))
	}
	runner, _ := open(t)
	follower, _ := open(t)
	var none []string
	ag := newAgent(t, runner, agenttest.NewMockScriptedLLM(agenttest.TextReply(chunks...)), agenttest.NewMockScriptedLLM(), &none,
		agentkit.WithDeltaMerging(100*time.Millisecond))
	other := newAgent(t, follower, agenttest.NewMockScriptedLLM(), agenttest.NewMockScriptedLLM(), &none)
	id, err := ag.Start(ctx, agentkit.RunRequest{Input: "x"})
	if err != nil {
		t.Fatal(err)
	}
	var text strings.Builder
	var last uint64
	deltas, ended := 0, false
	for !ended && ctx.Err() == nil {
		for ev, err := range other.Subscribe(ctx, id, last) {
			if err != nil {
				t.Fatal(err)
			}
			if ev.Type == agentkit.EventHeartbeat {
				continue
			}
			if ev.Seq != last+1 {
				t.Fatalf("seq %d after %d", ev.Seq, last)
			}
			last = ev.Seq
			if ev.Type == agentkit.EventTextDelta {
				text.WriteString(ev.Delta)
				deltas++
			}
			ended = ev.Type.Ends()
			break // 每读一条就断线重连
		}
	}
	if text.String() != strings.Join(chunks, "") {
		t.Errorf("text = %q", text.String())
	}
	if deltas == 0 || deltas > 20 {
		t.Errorf("%d delta events for %d chunks", deltas, len(chunks))
	}
	if err := ag.Shutdown(ctx); err != nil {
		t.Error(err)
	}
}

func TestMigrations(t *testing.T) {
	for _, d := range []Dialect{Postgres, SQLite} {
		ms, err := Migrations(d, "")
		if err != nil || len(ms) == 0 {
			t.Fatalf("%s: %v", d, err)
		}
		for i, m := range ms {
			if m.Version != i+1 || m.Name == "" || len(m.Statements) == 0 {
				t.Errorf("%s: migration %+v", d, m)
			}
			if sql := m.SQL(); strings.Contains(sql, "{{") || i == 0 && !strings.Contains(sql, "CREATE TABLE agentkit_runs (") || !strings.HasSuffix(sql, ";\n") {
				t.Errorf("%s: sql = %s", d, sql)
			}
		}
	}
	ms, err := Migrations(Postgres, "agent.kit_")
	if err != nil {
		t.Fatal(err)
	}
	if sql := ms[0].SQL(); !strings.Contains(sql, "CREATE INDEX kit_runs_root_idx ON agent.kit_runs") {
		t.Errorf("schema-qualified: %s", sql)
	}
	for _, bad := range []struct {
		d      Dialect
		prefix string
	}{{"mysql", ""}, {Postgres, "a;b"}, {Postgres, "a.b.c"}, {SQLite, "a.b_"}, {Postgres, strings.Repeat("x", 33)}} {
		if _, err := Migrations(bad.d, bad.prefix); err == nil {
			t.Errorf("Migrations(%q, %q) must fail", bad.d, bad.prefix)
		}
		if _, err := New(&sql.DB{}, Config{Dialect: bad.d, TablePrefix: bad.prefix}); err == nil {
			t.Errorf("New(%q, %q) must fail", bad.d, bad.prefix)
		}
	}
}

// 大量写入时，其他进程的单次写入不会被长时间阻塞。
func TestSQLiteWritesStayShort(t *testing.T) {
	open := openSQLite(t, "?_pragma=journal_mode(WAL)")
	a, _ := open(t)
	b, _ := open(t)
	ctx := context.Background()
	for i := range 3000 {
		ev := run.Event{RunID: "big", Type: run.EventTextDelta, Delta: "x"}
		if i == 2999 {
			ev.Type = run.EventRunCompleted
		}
		if _, err := a.Stores.Events.Append(ctx, ev); err != nil {
			t.Fatal(err)
		}
	}
	done := make(chan error, 1)
	go func() {
		n, err := a.PruneDeltas(ctx, time.Now().Add(time.Second))
		if err == nil && n != 2999 {
			err = fmt.Errorf("pruned %d", n)
		}
		done <- err
	}()
	var slowest time.Duration
	for running := true; running; {
		select {
		case err := <-done:
			if err != nil {
				t.Fatal(err)
			}
			running = false
		default:
		}
		start := time.Now()
		if _, err := b.Stores.Events.Append(ctx, run.Event{RunID: "other", Type: run.EventStepCompleted}); err != nil {
			t.Fatal(err)
		}
		slowest = max(slowest, time.Since(start))
	}
	t.Logf("slowest concurrent write: %s", slowest)
	if slowest > 2*time.Second {
		t.Errorf("a write was blocked for %s", slowest)
	}
}

func TestCancelledWriteReleasesLock(t *testing.T) {
	s, _ := openSQLite(t, "")(t)
	s.writeMu <- struct{}{}
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Millisecond)
	defer cancel()
	if _, err := s.Stores.Events.Append(ctx, run.Event{RunID: "r", Type: run.EventRunStarted}); !errors.Is(err, context.DeadlineExceeded) {
		t.Errorf("err = %v", err)
	}
	<-s.writeMu
	if ev, err := s.Stores.Events.Append(context.Background(), run.Event{RunID: "r", Type: run.EventRunStarted}); err != nil || ev.Seq != 1 {
		t.Errorf("seq = %d, %v", ev.Seq, err)
	}
}
