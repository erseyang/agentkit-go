package engine

import (
	"context"
	"errors"
	"fmt"
	"iter"
	"slices"
	"time"

	"go.qbxhub.com/agentkit-go/app/projection"
	"go.qbxhub.com/agentkit-go/app/runner"
	"go.qbxhub.com/agentkit-go/core/conversation"
	"go.qbxhub.com/agentkit-go/core/run"
	"go.qbxhub.com/agentkit-go/port"
)

// StartRequest 是一次新运行的请求。
type StartRequest struct {
	RunID     string // 可选，默认随机生成
	SessionID string // 非空时从会话加载历史，完成后追加 Turn
	// History 是调用方自行维护的历史（SessionID 非空时必须为空）。
	History []conversation.Message
	// Input 是本轮输入消息。
	Input          []conversation.Message
	Principal      run.Principal
	ResponseFormat *port.ResponseFormat
}

// execution 是一次运行（新运行或恢复）在本实例上的执行状态，只被一个协程使用。
type execution struct {
	e         *Engine
	stores    Stores
	run       *run.Run
	principal run.Principal
	budget    *run.CallBudget
	refs      *run.RefTable
	chain     []string // 父链路上的 Agent（不含本 Agent）
	proj      *projection.Projector
	forward   *projection.Projector // 子运行：把审批、引用与可选的进度事件转发到根运行事件流
	progress  bool                  // 是否转发进度事件，调用树共用根运行的配置
	release   func()
	abort     context.CancelCauseFunc // 停止执行，hold 之后有效
	eventErr  error                   // 首个写入失败的事件错误：运行必须以失败结束
	err       error                   // 失败原因（Stream 用来返回原始错误）
	hook      BeforeResumeFunc        // 本 Agent 的 BeforeResume，未设置时沿用父 Agent 的

	lease     *keeper     // 本运行的租约；存储不支持时为 nil
	leaseCfg  LeaseConfig // 调用树共用根运行的配置
	rootToken int64       // 根运行的令牌，用于向根事件流转发

	children    *usageMeter        // 后代子运行的累计用量
	parentUsage *usageMeter        // 子运行：父运行的 children
	counted     conversation.Usage // 子运行：挂起前已计入父运行的累计用量
}

// parentInfo 经 ctx 传给子 Agent 工具。
type parentInfo struct {
	stores    Stores
	runID     string
	rootID    string
	chain     []string // 含父 Agent
	principal run.Principal
	blob      []byte
	budget    *run.CallBudget
	refs      *run.RefTable
	usage     *usageMeter // 父运行的 children
	hook      BeforeResumeFunc
	leaseCfg  LeaseConfig
	rootToken int64
	progress  bool
}

type parentKey struct{}

func withParent(ctx context.Context, p *parentInfo) context.Context {
	return context.WithValue(ctx, parentKey{}, p)
}

func parentFrom(ctx context.Context) *parentInfo {
	p, _ := ctx.Value(parentKey{}).(*parentInfo)
	return p
}

// hold 开始持有租约，返回执行应使用的 ctx。结束后必须调用 stop。
func (x *execution) hold(ctx context.Context) (_ context.Context, stop func()) {
	ctx, cancel := context.WithCancelCause(ctx)
	x.abort = cancel
	ctx, release := x.lease.hold(ctx)
	return ctx, func() {
		release()
		cancel(nil)
	}
}

// eventFailed 记录事件写入失败并停止执行：不能丢掉事件后继续。
func (x *execution) eventFailed(err error) {
	if x.eventErr == nil {
		x.eventErr = fmt.Errorf("%w: %w", run.ErrEventStore, err)
	}
	if x.abort != nil {
		x.abort(x.eventErr)
	}
}

// emitFinal 写入状态已保存、无法再撤回的事件，失败时短暂重试。
func emitFinal(ctx context.Context, p *projection.Projector, ev run.Event) (run.Event, error) {
	for i := 0; ; i++ {
		stored, err := p.Emit(ctx, ev)
		if err == nil || errors.Is(err, run.ErrLeaseLost) {
			return stored, err
		}
		if i == len(saveRetryDelays) {
			return stored, fmt.Errorf("%w: %w", run.ErrEventStore, err)
		}
		time.Sleep(saveRetryDelays[i])
	}
}

func (x *execution) emit(ctx context.Context, ev run.Event) run.Event {
	write := x.proj.Emit
	if ev.Type.Ends() {
		write = func(ctx context.Context, ev run.Event) (run.Event, error) { return emitFinal(ctx, x.proj, ev) }
	}
	stored, err := write(ctx, ev)
	if errors.Is(err, run.ErrLeaseLost) {
		x.lease.lose()
		return stored
	}
	if err != nil {
		x.eventFailed(err)
		return stored
	}
	if x.forward != nil && x.forwards(ev) {
		ev.ChildRunID = x.run.ID
		if _, err := x.forward.Emit(ctx, ev); err != nil && !errors.Is(err, run.ErrLeaseLost) {
			x.eventFailed(fmt.Errorf("forward to root run: %w", err))
		}
	}
	return stored
}

// forwards 报告子运行的事件是否转发到根运行。
//
// 结束事件不能转发：订阅方会以为根运行已结束。model_call 也不能，否则用量会重复统计。
func (x *execution) forwards(ev run.Event) bool {
	switch ev.Type {
	case run.EventApprovalRequested, run.EventReferencesAdded:
		return true
	case run.EventKnowledgeRetrieved:
		return x.progress || len(ev.Retrieval.Chunks) > 0
	case run.EventRunStarted, run.EventRunResumed, run.EventToolCall, run.EventToolResult, run.EventStepCompleted:
		return x.progress
	}
	return false
}

// prepareStart 校验请求、准入、加载会话并创建 Run。成功后调用方必须调用 x.release。
func (e *Engine) prepareStart(ctx context.Context, req StartRequest) (*execution, runner.Request, error) {
	stores := e.cfg.Stores
	if req.SessionID != "" && len(req.History) > 0 {
		return nil, runner.Request{}, errors.New("engine: History must be empty when SessionID is set")
	}
	if req.SessionID != "" && stores.Sessions == nil {
		return nil, runner.Request{}, errors.New("engine: SessionID requires a session repository")
	}
	release := func() {}
	if a := e.cfg.Admission; a != nil {
		rel, err := a.Admit(ctx, req.Principal)
		if err != nil {
			return nil, runner.Request{}, err
		}
		release = rel
	}
	fail := func(err error) (*execution, runner.Request, error) {
		release()
		return nil, runner.Request{}, err
	}

	history := req.History
	var (
		sessVer    int64
		bounds     []int
		summary    string
		cursorBase int
	)
	if req.SessionID != "" {
		s, err := e.loadSession(ctx, req.SessionID)
		if err != nil {
			return fail(err)
		}
		if s.WaitingRunID != "" && !e.cfg.AllowRunsWhileWaiting {
			return fail(fmt.Errorf("%w: %s", ErrSessionWaiting, s.WaitingRunID))
		}
		history, bounds = s.Window()
		sessVer, summary, cursorBase = s.Version, s.Summary, s.SummaryCursor
	}
	blob, err := e.cfg.Codec.Encode(req.Principal)
	if err != nil {
		return fail(fmt.Errorf("engine: encode principal: %w", err))
	}
	id := req.RunID
	if id == "" {
		id = runner.NewID()
	}
	now := time.Now()
	r := &run.Run{
		ID: id, RootID: id, SessionID: req.SessionID, AgentName: e.name,
		Status: run.StatusRunning, Principal: blob, CreatedAt: now, UpdatedAt: now,
	}
	lease, err := createRun(ctx, stores, r, e.cfg.Lease)
	if err != nil {
		return fail(err)
	}
	x := &execution{
		e: e, stores: stores, run: r, principal: req.Principal,
		budget:  run.NewCallBudget(e.cfg.Runner.Config().Budget),
		refs:    run.NewRefTable(nil),
		proj:    e.projector(stores, id, req.Principal),
		release: release,
		hook:    e.cfg.BeforeResume,

		lease: lease, leaseCfg: e.cfg.Lease, rootToken: lease.token(), progress: e.cfg.SubAgentProgress,
		children: newUsageMeter(conversation.Usage{}),
	}
	x.proj.Token = lease.token()
	msgs := append(slices.Clone(history), req.Input...)
	rreq := runner.Request{
		Messages:       msgs,
		TurnStart:      len(history),
		SessionVersion: sessVer,
		TurnBounds:     bounds,
		Summary:        summary,
		CursorBase:     cursorBase,
		ResponseFormat: req.ResponseFormat,
	}
	return x, rreq, nil
}

func (e *Engine) loadSession(ctx context.Context, id string) (*conversation.Session, error) {
	repo := e.cfg.Stores.Sessions
	s, err := repo.Get(ctx, id)
	if errors.Is(err, conversation.ErrSessionNotFound) {
		s = &conversation.Session{ID: id}
		if err = repo.Create(ctx, s); errors.Is(err, conversation.ErrSessionExists) {
			return repo.Get(ctx, id)
		}
	}
	return s, err
}

// Start 在后台启动运行并立即返回 runID。运行不随 ctx 取消（使用 RunTimeout），
// 调用方随后用 Subscribe 按序号读取事件，断线后可从最后的序号续读。
func (e *Engine) Start(ctx context.Context, req StartRequest) (string, error) {
	x, rreq, err := e.prepareStart(ctx, req)
	if err != nil {
		return "", err
	}
	rctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), e.cfg.RunTimeout)
	e.launch(rctx, cancel, x, func(ctx context.Context) { x.runFresh(ctx, rreq) })
	return x.run.ID, nil
}

// Stream 启动运行并直接推送事件，运行与 ctx 绑定：ctx 取消或消费端 break 时运行被取消，
// 返回前等待全部协程退出。挂起时以 run_waiting 结束，之后可用 Resume 继续。
func (e *Engine) Stream(ctx context.Context, req StartRequest) iter.Seq2[run.Event, error] {
	return func(yield func(run.Event, error) bool) {
		x, rreq, err := e.prepareStart(ctx, req)
		if err != nil {
			yield(run.Event{}, err)
			return
		}
		e.attach(ctx, x, func(ctx context.Context) { x.runFresh(ctx, rreq) }, yield)
	}
}

// launch 在后台协程执行 body，并登记以便 Cancel / Shutdown。
func (e *Engine) launch(ctx context.Context, cancel context.CancelFunc, x *execution, body func(context.Context)) <-chan struct{} {
	done := make(chan struct{})
	id := x.run.ID
	e.mu.Lock()
	a := &activeRun{cancel: cancel}
	e.active[id] = a
	e.mu.Unlock()
	e.wg.Add(1)
	go func() {
		defer e.wg.Done()
		defer close(done)
		defer cancel()
		defer x.release()
		defer func() {
			e.mu.Lock()
			if e.active[id] == a { // 挂起后可能已被重新恢复
				delete(e.active, id)
			}
			e.mu.Unlock()
		}()
		ctx, stop := x.hold(ctx)
		defer stop()
		body(ctx)
	}()
	return done
}

// attach 在后台执行 body，同时从事件流读取并推送给 yield；消费端停止时取消运行并等待退出。
func (e *Engine) attach(ctx context.Context, x *execution, body func(context.Context), yield func(run.Event, error) bool) {
	rctx, cancel := context.WithCancel(ctx)
	done := e.launch(rctx, cancel, x, body)
	defer func() {
		cancel()
		<-done
	}()
	// 订阅不随 ctx 取消：ctx 取消后运行会写入终态事件，需要读到它再结束。
	for ev, err := range e.subscribe(context.WithoutCancel(ctx), x.stores, x.run.ID, 0, done) {
		if ev.Type == run.EventRunFailed || ev.Type == run.EventRunCancelled {
			<-done
			if x.err != nil {
				err = x.err
			}
		}
		if !yield(ev, err) || ev.Type.Ends() {
			return
		}
	}
}

// Subscribe 读取 runID 在 afterSeq 之后的事件，直到出现结束事件（完成 / 失败 / 挂起 /
// 取消 / 过期）。空闲时每隔 Heartbeat 推送一个不落库的 heartbeat 事件（Seq 为最后已读序号）。
//
// 挂起的运行恢复后会在同一事件流继续追加事件：读到 run_waiting 后，
// 以它的 Seq 再次订阅即可接着读。
func (e *Engine) Subscribe(ctx context.Context, runID string, afterSeq uint64) iter.Seq2[run.Event, error] {
	return e.subscribe(ctx, e.cfg.Stores, runID, afterSeq, nil)
}

// endEventGrace 是运行状态变为结束后，等待其结束事件写入的最长时间。
const endEventGrace = 5 * time.Second

// endedBefore 报告序号不大于 seq 的事件中是否已有终态的结束事件，即订阅者已经读过它。
func endedBefore(ctx context.Context, sink run.EventSink, runID string, seq uint64) bool {
	evs, err := sink.Read(ctx, runID, 0, 0)
	if err != nil {
		return true
	}
	for _, ev := range evs {
		if ev.Seq <= seq && ev.Type.Ends() && ev.Type != run.EventRunWaiting {
			return true
		}
	}
	return false
}

func (e *Engine) subscribe(ctx context.Context, stores Stores, runID string, afterSeq uint64, done <-chan struct{}) iter.Seq2[run.Event, error] {
	return func(yield func(run.Event, error) bool) {
		if _, err := stores.Runs.Get(ctx, runID); err != nil {
			yield(run.Event{}, err)
			return
		}
		last := afterSeq
		for {
			evs, err := stores.Events.Read(ctx, runID, last, 256)
			if err != nil {
				yield(run.Event{}, err)
				return
			}
			for _, ev := range evs {
				last = ev.Seq
				var everr error
				if ev.Type == run.EventRunFailed {
					everr = &RunError{Code: ev.Code, Message: ev.Error}
				}
				if !yield(ev, everr) || ev.Type.Ends() {
					return
				}
			}
			if len(evs) > 0 {
				continue
			}
			if done == nil {
				// 运行已终止且没有更多事件：直接结束，避免永远等待。
				if r, err := stores.Runs.Get(ctx, runID); err == nil && r.Status.Terminal() {
					if more, _ := stores.Events.Read(ctx, runID, last, 1); len(more) > 0 {
						continue
					}
					// 结束事件在状态之后写入：刚结束的运行再等一小会儿，避免漏掉它。
					left := endEventGrace - time.Since(r.UpdatedAt)
					if left <= 0 || endedBefore(ctx, stores.Events, runID, last) {
						return
					}
					wctx, cancel := context.WithTimeout(ctx, min(left, endEventGrace))
					err := stores.Events.Wait(wctx, runID, last)
					cancel()
					if err != nil {
						return
					}
					continue
				}
			}
			wctx, cancel := context.WithTimeout(ctx, e.cfg.Heartbeat)
			err = stores.Events.Wait(wctx, runID, last)
			cancel()
			if ctx.Err() != nil {
				return
			}
			if err != nil {
				select {
				case <-done:
					// 运行协程已退出却没有结束事件（只在存储故障时发生）。
					yield(run.Event{}, errors.New("engine: run exited without a final event"))
					return
				default:
				}
				if !yield(run.Event{Type: run.EventHeartbeat, RunID: runID, Seq: last, Time: time.Now()}, nil) {
					return
				}
			}
		}
	}
}

func (x *execution) runFresh(ctx context.Context, rreq runner.Request) {
	x.emit(ctx, run.Event{Type: run.EventRunStarted})
	x.finish(ctx, x.execute(ctx, rreq))
}

// execute 运行 Runner 并把事件投影出去。
func (x *execution) execute(ctx context.Context, rreq runner.Request) runner.Outcome {
	e := x.e
	rreq.RunID, rreq.RootRunID = x.run.ID, x.run.RootID
	rreq.Chain = x.chain
	rreq.Budget = x.budget
	rreq.Refs = x.refs
	rreq.Approvals = x.stores.Approvals
	rreq.Principal = x.principal
	rreq.OnPending = func(ctx context.Context) {
		if x.run.Status == run.StatusRunning {
			err := updateRun(ctx, x.stores.Runs, x.run, func(r *run.Run) error {
				return r.TransitionTo(run.StatusPartiallyWaiting, time.Now())
			})
			if x.lease.taken(err) {
				x.lease.lose()
			}
		}
	}
	ctx = withParent(ctx, x.asParent())
	return e.cfg.Runner.Execute(ctx, rreq, func(ev run.Event) { x.emit(ctx, ev) })
}

// asParent 返回传给子 Agent 工具的父运行信息。
func (x *execution) asParent() *parentInfo {
	return &parentInfo{
		stores: x.stores, runID: x.run.ID, rootID: x.run.RootID,
		chain:     append(slices.Clone(x.chain), x.e.name),
		principal: x.principal, blob: x.run.Principal, budget: x.budget, refs: x.refs, usage: x.children, hook: x.hook,
		leaseCfg: x.leaseCfg, rootToken: x.rootToken, progress: x.progress,
	}
}

// finish 持久化结局并写入结束事件，返回实际结局（保存失败时会变为 failed）。持久化不随 ctx 取消。
// 失去租约时什么也不写，结局以接管者写入的为准。
func (x *execution) finish(ctx context.Context, out runner.Outcome) runner.Outcome {
	interrupted := errors.Is(context.Cause(ctx), run.ErrInterrupted)
	ctx = context.WithoutCancel(ctx)
	repo := x.stores.Runs
	now := time.Now()
	// 先确认租约再写会话与状态：之后的一个 TTL 内不会被接管。
	switch held, lost := x.lease.confirm(ctx); {
	case lost:
		x.settleUsage(out.Usage)
		return x.lostOutcome(out)
	case !held && out.Status != run.StatusFailed, interrupted && errors.Is(out.Err, context.Canceled):
		out.Status, out.Err = run.StatusFailed, run.ErrInterrupted
	case x.eventErr != nil && (out.Status != run.StatusFailed || errors.Is(out.Err, context.Canceled)):
		out.Status, out.Err = run.StatusFailed, x.eventErr
	}
	if out.Status == run.StatusCompleted {
		if err := x.appendTurn(ctx, out); err != nil {
			out.Status, out.Err = run.StatusFailed, fmt.Errorf("append session turn: %w", err)
		}
	}
	if out.Status == run.StatusWaiting {
		if err := x.markSessionWaiting(ctx, out.Checkpoint); err != nil {
			out.Status, out.Err = run.StatusFailed, fmt.Errorf("mark session waiting: %w", err)
		}
	}

	total := x.settleUsage(out.Usage)
	if out.Status == run.StatusWaiting {
		out.Checkpoint.ChildUsage = x.children.get()
		// 快照没有存下来就无法恢复：不能报告等待审批，否则批准后什么也不会发生。
		err := updateRun(ctx, repo, x.run, func(r *run.Run) error { return r.Suspend(out.Checkpoint, now) })
		if x.lease.taken(err) {
			return x.lostOutcome(out)
		}
		if err != nil {
			out.Status, out.Err = run.StatusFailed, fmt.Errorf("save suspended run: %w", err)
		} else if x.lease != nil {
			// 挂起前最后一刻的取消请求：保存之后不会再有新请求，此时检查不会遗漏。
			if requested, err := x.lease.renew(ctx); err == nil && requested {
				out.Status, out.Err = run.StatusFailed, context.Canceled
			}
		}
	}
	switch out.Status {
	case run.StatusCompleted:
		err := updateRun(ctx, repo, x.run, func(r *run.Run) error {
			if r.Status == run.StatusPartiallyWaiting {
				_ = r.TransitionTo(run.StatusRunning, now)
			}
			r.FinalAnswer = out.Message.Text()
			r.Checkpoint = nil
			return r.TransitionTo(run.StatusCompleted, now)
		})
		if x.lease.taken(err) {
			return x.lostOutcome(out)
		}
		x.emit(ctx, run.Event{Type: run.EventRunCompleted, Step: out.Checkpoint.Step, Message: &out.Message, Usage: &out.Usage, TotalUsage: &total, References: out.Checkpoint.References})
		return out
	case run.StatusWaiting:
		x.emit(ctx, run.Event{
			Type: run.EventRunWaiting, Step: out.Checkpoint.Step, Message: &out.Message, Usage: &out.Usage, TotalUsage: &total,
			ApprovalIDs: out.Checkpoint.Awaiting, References: out.Checkpoint.References,
		})
		return out
	}

	x.err = out.Err
	status, typ := run.StatusFailed, run.EventRunFailed
	if errors.Is(out.Err, context.Canceled) {
		status, typ = run.StatusCancelled, run.EventRunCancelled
	}
	err := updateRun(ctx, repo, x.run, func(r *run.Run) error {
		r.Error = out.Err.Error()
		return r.TransitionTo(status, now)
	})
	if x.lease.taken(err) {
		return out // 结局以接管者（或直接取消挂起运行的一方）写入的为准
	}
	// 运行不会再恢复：清除它此前挂起时留下的标记，否则会话会一直拒绝新运行。
	clearSessionWaiting(ctx, x.stores.Sessions, x.run.SessionID, x.run.ID)
	x.emit(ctx, run.Event{Type: typ, Usage: &out.Usage, TotalUsage: &total, Error: out.Err.Error(), Code: errorCode(out.Err)})
	return out
}

// appendTurn 把本轮消息作为一个原子 Turn 追加到会话（乐观锁）。
func (x *execution) appendTurn(ctx context.Context, out runner.Outcome) error {
	repo := x.stores.Sessions
	if x.run.SessionID == "" || repo == nil {
		return nil
	}
	cp := out.Checkpoint
	s, err := repo.Get(ctx, x.run.SessionID)
	if err != nil {
		return err
	}
	expected := cp.SessionVersion
	if x.e.cfg.AllowRunsWhileWaiting {
		expected = s.Version
	}
	turn := conversation.Turn{RunID: x.run.ID, Messages: slices.Clone(cp.Messages[cp.TurnStart:]), Usage: out.Usage}
	if cp.CompactedTurns > 0 {
		s.AdvanceSummary(cp.CursorBase+cp.CompactedTurns, cp.Summary)
	}
	if err := s.AppendTurn(expected, turn); err != nil {
		return err
	}
	return repo.Save(ctx, s, expected)
}

// markSessionWaiting 在会话上标记挂起的运行，并把新版本写回检查点。
func (x *execution) markSessionWaiting(ctx context.Context, cp *run.Checkpoint) error {
	repo := x.stores.Sessions
	if x.run.SessionID == "" || repo == nil || x.e.cfg.AllowRunsWhileWaiting {
		return nil
	}
	s, err := repo.Get(ctx, x.run.SessionID)
	if err != nil {
		return err
	}
	if s.WaitingRunID == x.run.ID {
		return nil // 再次挂起：标记已存在
	}
	prev := cp.SessionVersion
	if err := s.MarkWaiting(prev, x.run.ID); err != nil {
		return err
	}
	if err := repo.Save(ctx, s, prev); err != nil {
		return err
	}
	cp.SessionVersion = s.Version
	return nil
}

// clearSessionWaiting 在运行取消 / 过期时清除会话上的挂起标记。
func clearSessionWaiting(ctx context.Context, repo conversation.SessionRepository, sessionID, runID string) {
	if sessionID == "" || repo == nil {
		return
	}
	for range 3 {
		s, err := repo.Get(ctx, sessionID)
		if err != nil {
			return
		}
		prev := s.Version
		if !s.ClearWaiting(runID) {
			return
		}
		if err := repo.Save(ctx, s, prev); !errors.Is(err, conversation.ErrVersionConflict) {
			return
		}
	}
}
