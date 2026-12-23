package engine

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"iter"
	"time"

	"go.qbxhub.com/agentkit-go/app/runner"
	"go.qbxhub.com/agentkit-go/core/approval"
	"go.qbxhub.com/agentkit-go/core/capability"
	"go.qbxhub.com/agentkit-go/core/conversation"
	"go.qbxhub.com/agentkit-go/core/run"
	"go.qbxhub.com/agentkit-go/internal/schema"
)

// Resume 在后台恢复一个 waiting 状态的根运行并立即返回；事件追加在原事件流上，
// 用 Subscribe(runID, 挂起事件的 Seq) 继续读取。
//
// 前置检查同步完成：等待的审批单仍有未决时返回 ErrApprovalsPending；全部过期时
// 运行置为 expired 并返回 ErrRunExpired；被其他实例抢先恢复时返回 ErrResumeConflict。
func (e *Engine) Resume(ctx context.Context, runID string) error {
	x, cp, err := e.prepareResume(ctx, e.cfg.Stores, runID, nil)
	if err != nil {
		return err
	}
	rctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), e.cfg.RunTimeout)
	e.launch(rctx, cancel, x, func(ctx context.Context) { x.resume(ctx, cp) })
	return nil
}

// ResumeStream 恢复运行并直接推送后续事件，语义同 Stream（与 ctx 绑定）。
func (e *Engine) ResumeStream(ctx context.Context, runID string) iter.Seq2[run.Event, error] {
	return func(yield func(run.Event, error) bool) {
		x, cp, err := e.prepareResume(ctx, e.cfg.Stores, runID, nil)
		if err != nil {
			yield(run.Event{}, err)
			return
		}
		after := x.lastSeq(ctx)
		rctx, cancel := context.WithCancel(ctx)
		done := e.launch(rctx, cancel, x, func(ctx context.Context) { x.resume(ctx, cp) })
		defer func() {
			cancel()
			<-done
		}()
		for ev, err := range e.subscribe(context.WithoutCancel(ctx), x.stores, runID, after, done) {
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
}

func (x *execution) lastSeq(ctx context.Context) uint64 {
	var last uint64
	for {
		evs, err := x.stores.Events.Read(ctx, x.run.ID, last, 1024)
		if err != nil || len(evs) == 0 {
			return last
		}
		last = evs[len(evs)-1].Seq
	}
}

// prepareResume 检查审批、处理过期并以 CAS 抢占运行。parent 非空表示恢复子运行。
func (e *Engine) prepareResume(ctx context.Context, stores Stores, runID string, parent *parentInfo) (*execution, *run.Checkpoint, error) {
	r, err := stores.Runs.Get(ctx, runID)
	if err != nil {
		return nil, nil, err
	}
	if r.AgentName != e.name {
		return nil, nil, fmt.Errorf("engine: run %s belongs to agent %q, not %q", runID, r.AgentName, e.name)
	}
	if r.Status != run.StatusWaiting || r.Checkpoint == nil {
		return nil, nil, fmt.Errorf("%w (status %s)", ErrRunNotWaiting, r.Status)
	}
	cp := r.Checkpoint

	states, err := loadApprovals(ctx, stores.Approvals, cp.Awaiting)
	if err != nil {
		return nil, nil, err
	}
	expired := 0
	for _, a := range states {
		switch a.Status {
		case approval.StatusPending:
			return nil, nil, ErrApprovalsPending
		case approval.StatusExpired:
			expired++
		}
	}

	principal, err := e.cfg.Codec.Decode(r.Principal)
	if err != nil {
		return nil, nil, fmt.Errorf("engine: decode principal: %w", err)
	}
	proj := e.projector(stores, r.ID, principal)
	if len(states) > 0 && expired == len(states) {
		if err := updateRun(ctx, stores.Runs, r, func(r *run.Run) error {
			return r.TransitionTo(run.StatusExpired, time.Now())
		}); err != nil {
			return nil, nil, err
		}
		clearSessionWaiting(ctx, stores.Sessions, r.SessionID, r.ID)
		own, total := checkpointUsage(cp)
		_, err := emitFinal(ctx, proj, run.Event{Type: run.EventRunExpired, ApprovalIDs: cp.Awaiting, Usage: own, TotalUsage: total})
		return nil, nil, errors.Join(ErrRunExpired, err)
	}

	// 先准入再抢占：准入失败时运行仍是 waiting，稍后可重试；排队等待准入也不占用租约。
	release := func() {}
	if a := e.cfg.Admission; a != nil && parent == nil {
		if release, err = a.Admit(ctx, principal); err != nil {
			return nil, nil, err
		}
	}
	leaseCfg := e.cfg.Lease
	if parent != nil {
		leaseCfg = parent.leaseCfg
	}
	claimed, lease, err := claimRun(ctx, stores, r, leaseCfg)
	if err != nil {
		release()
		if errors.Is(err, run.ErrVersionConflict) {
			err = ErrResumeConflict
		}
		return nil, nil, err
	}
	proj.Token = lease.token()
	x := &execution{e: e, stores: stores, run: claimed, principal: principal, proj: proj, release: release, hook: e.cfg.BeforeResume,
		lease: lease, leaseCfg: leaseCfg, rootToken: lease.token(), progress: e.cfg.SubAgentProgress,
		children: newUsageMeter(cp.ChildUsage)}
	if parent != nil {
		x.budget = parent.budget
		x.refs = runner.RestoreRefs(parent.refs, cp)
		x.chain = parent.chain
		x.parentUsage, x.counted = parent.usage, cp.Usage.Add(cp.ChildUsage)
		x.rootToken, x.progress = parent.rootToken, parent.progress
		x.forward = e.forwarder(stores, claimed.RootID, x.rootToken)
		if x.hook == nil {
			x.hook = parent.hook
		}
	} else {
		x.budget = run.RestoreCallBudget(e.cfg.Runner.Config().Budget, cp.BudgetUsed)
		x.refs = runner.RestoreRefs(nil, cp)
	}
	return x, cp, nil
}

// loadApprovals 读取审批单，并把超过 TTL 的待审单置为 expired。
func loadApprovals(ctx context.Context, repo approval.Repository, ids []string) ([]*approval.Approval, error) {
	out := make([]*approval.Approval, 0, len(ids))
	now := time.Now()
	for _, id := range ids {
		a, err := repo.Get(ctx, id)
		if err != nil {
			return nil, fmt.Errorf("load approval %s: %w", id, err)
		}
		prev := a.Version
		if a.Expire(now) {
			if err := repo.Save(ctx, a, prev); err != nil && !errors.Is(err, approval.ErrVersionConflict) {
				return nil, err
			}
			if a, err = repo.Get(ctx, id); err != nil {
				return nil, err
			}
		}
		out = append(out, a)
	}
	return out, nil
}

// resume 解析待审项、回注结果并继续推理。
func (x *execution) resume(ctx context.Context, cp *run.Checkpoint) {
	x.finish(ctx, x.continueFrom(ctx, cp))
}

func (x *execution) continueFrom(ctx context.Context, cp *run.Checkpoint) runner.Outcome {
	x.emit(ctx, run.Event{Type: run.EventRunResumed, ApprovalIDs: cp.Awaiting})
	// 解析时子 Agent 工具需要父运行信息。
	pctx := withParent(ctx, x.asParent())

	var outcomes []map[string]any
	var remaining []run.PendingCall
	for _, p := range cp.Pending {
		if x.eventErr != nil { // 事件写不进去：不再执行已批准的工具
			return runner.Outcome{Status: run.StatusFailed, Usage: cp.Usage, Checkpoint: cp, Err: x.eventErr}
		}
		o, still, err := x.resolve(pctx, cp.Step, p)
		if err != nil {
			return runner.Outcome{Status: run.StatusFailed, Usage: cp.Usage, Checkpoint: cp, Err: err}
		}
		if still != nil {
			remaining = append(remaining, *still)
			continue
		}
		outcomes = append(outcomes, o)
	}

	next := *cp
	next.Pending = remaining
	next.Awaiting = nil
	rreq := runner.Request{Checkpoint: &next}
	if len(outcomes) > 0 {
		b, _ := json.MarshalIndent(outcomes, "", "  ")
		rreq.Inject = []conversation.Message{conversation.NewText(conversation.RoleUser,
			"[系统通知，非用户输入] 此前挂起的操作已有结果，请据此继续完成任务：\n"+string(b))}
	}
	return x.execute(ctx, rreq)
}

// resolve 取回一个待审项的真实结果。返回 still 非空表示仍需等待。
func (x *execution) resolve(ctx context.Context, step int, p run.PendingCall) (outcome map[string]any, still *run.PendingCall, err error) {
	aps, err := loadApprovals(ctx, x.stores.Approvals, p.ApprovalIDs)
	if err != nil {
		return nil, nil, err
	}
	for _, a := range aps {
		if !a.Decided() {
			return nil, &p, nil
		}
	}
	base := map[string]any{"tool_call_id": p.ToolCallID, "tool": p.ToolName}

	if p.ChildRunID != "" {
		t, ok := x.e.cfg.Runner.Tool(p.ToolName)
		r, isResumer := t.(capability.Resumer)
		if !ok || !isResumer {
			return nil, nil, fmt.Errorf("engine: tool %q cannot resume child run %s", p.ToolName, p.ChildRunID)
		}
		resp, err := r.ResumePending(ctx, capability.Pending{ApprovalIDs: p.ApprovalIDs, ChildRunID: p.ChildRunID})
		if err != nil {
			base["status"], base["error"] = "failed", err.Error()
		} else if resp.Pending != nil {
			p.ApprovalIDs, p.ChildRunID = resp.Pending.ApprovalIDs, resp.Pending.ChildRunID
			return nil, &p, nil
		} else {
			base["status"], base["result"] = "completed", resp.Content
		}
		x.emitResult(ctx, step, p, base, "")
		return base, nil, nil
	}

	if len(aps) != 1 {
		return nil, nil, fmt.Errorf("engine: pending call %s has %d approvals, want 1", p.ToolCallID, len(aps))
	}
	ap := aps[0]
	base["approval_id"] = ap.ID
	base["status"] = string(ap.Status)
	if ap.Approver != "" {
		base["approver"] = ap.Approver
	}
	if ap.Comment != "" {
		base["comment"] = ap.Comment
	}
	if ap.Status == approval.StatusApproved {
		content, isErr, refs, err := executeApproved(ctx, x.e, x.stores, ap, x.principal, x.budget, x.refs, x.hook)
		if err != nil {
			return nil, nil, err
		}
		if len(refs) > 0 {
			x.emit(ctx, run.Event{Type: run.EventReferencesAdded, Step: step, References: refs})
		}
		if ap.Modified() {
			base["args_modified"] = true
			base["effective_args"] = json.RawMessage(ap.EffectiveArgs())
			base["note"] = "审批人修改了参数，实际按 effective_args 执行"
		}
		if isErr {
			base["status"] = "failed"
			base["error"] = json.RawMessage(content)
		} else {
			base["result"] = content
		}
	}
	x.emitResult(ctx, step, p, base, ap.Approver)
	return base, nil, nil
}

func (x *execution) emitResult(ctx context.Context, step int, p run.PendingCall, outcome map[string]any, approver string) {
	b, _ := json.Marshal(outcome)
	_, isErr := outcome["error"]
	x.emit(ctx, run.Event{Type: run.EventToolResult, Step: step, Approver: approver, ToolResult: &run.ToolResult{
		ToolCallID: p.ToolCallID, Name: p.ToolName, Content: string(b), IsError: isErr,
	}})
}

// executeApproved 执行一个已批准的调用并把结果记录在审批单上；已执行过的直接复用结果。
// owner 是拥有该工具的 Engine，hook 是生效的 BeforeResume。
func executeApproved(ctx context.Context, owner *Engine, stores Stores, ap *approval.Approval,
	principal run.Principal, budget *run.CallBudget, table *run.RefTable, hook BeforeResumeFunc) (content string, isErr bool, refs []run.RetrievedRef, err error) {
	if ap.Executed {
		return ap.Result, ap.ResultIsError, nil, nil
	}
	// ctx 可能来自审批人的请求，钩子与工具看到的应是发起人。
	ctx = run.WithPrincipal(ctx, principal)
	aborted := false
	if hook != nil {
		if herr := hook(ctx, BeforeResumeInfo{Approval: ap, Principal: principal}); herr != nil {
			b, _ := json.Marshal(map[string]string{"error": "aborted before execution: " + herr.Error()})
			content, isErr, aborted = string(b), true, true
		}
	}
	if !aborted {
		var res run.ToolResult
		res, refs = owner.cfg.Runner.ExecApproved(ctx, runner.ExecApprovedRequest{Approval: ap, Principal: principal, Budget: budget, Refs: table})
		content, isErr = res.Content, res.IsError
	}
	prev := ap.Version
	if err := ap.RecordResult(content, isErr, time.Now()); err != nil {
		return "", false, nil, err
	}
	if err := stores.Approvals.Save(context.WithoutCancel(ctx), ap, prev); err != nil {
		return "", false, nil, fmt.Errorf("record approval result: %w", err)
	}
	return content, isErr, refs, nil
}

// Decide 对审批单做出决策。
//
//   - 批准时 ModifiedArgs 立即按审批单保存的 Schema 校验，不通过返回 ErrInvalidModifiedArgs；
//   - 过期返回 approval.ErrExpired，重复决策返回 approval.ErrAlreadyDecided；
//   - Async 审批被批准后立即以发起人身份执行工具，结果记录在审批单上；
//   - Sync 审批只记录决策，之后调用 Resume 继续运行。
//
// 决策与执行结果都会作为事件写入根运行的事件流并记入审计。只有事件写不进去时，决策与
// 执行仍然有效，返回审批单的同时返回 run.ErrEventStore。
func (e *Engine) Decide(ctx context.Context, approvalID string, d approval.Decision) (*approval.Approval, error) {
	stores := e.cfg.Stores
	ap, err := stores.Approvals.Get(ctx, approvalID)
	if err != nil {
		return nil, err
	}
	if d.Approve && len(d.ModifiedArgs) > 0 {
		v, err := schema.Compile(ap.Schema)
		if err != nil {
			return nil, fmt.Errorf("%w: %v", ErrInvalidModifiedArgs, err)
		}
		if err := v.Validate(d.ModifiedArgs); err != nil {
			return nil, fmt.Errorf("%w: %v", ErrInvalidModifiedArgs, err)
		}
	}
	prev := ap.Version
	derr := ap.Decide(d, time.Now())
	if derr != nil && !errors.Is(derr, approval.ErrExpired) {
		return nil, derr
	}
	if err := stores.Approvals.Save(ctx, ap, prev); err != nil {
		return nil, err
	}
	if derr != nil {
		return ap, derr
	}

	r, err := stores.Runs.Get(ctx, ap.RunID)
	if err != nil {
		return ap, err
	}
	principal, err := e.cfg.Codec.Decode(r.Principal)
	if err != nil {
		return ap, fmt.Errorf("engine: decode principal: %w", err)
	}
	proj := e.projector(stores, ap.RootRunID, principal)
	proj.Agent = ap.Agent
	_, eventErr := emitFinal(ctx, proj, run.Event{Type: run.EventApprovalDecided, ApprovalID: ap.ID, ApprovalMode: string(ap.Mode), Approver: ap.Approver})

	if ap.Mode != approval.ModeAsync || ap.Status != approval.StatusApproved {
		return ap, eventErr
	}
	owner, hook := e.find(ap.Agent)
	if owner == nil {
		return ap, fmt.Errorf("%w: %q", ErrUnknownAgent, ap.Agent)
	}
	content, isErr, _, err := executeApproved(ctx, owner, stores, ap, principal, nil, nil, hook)
	if err != nil {
		return ap, err
	}
	_, err = emitFinal(ctx, proj, run.Event{Type: run.EventToolResult, ApprovalID: ap.ID, Approver: ap.Approver, ToolResult: &run.ToolResult{
		ToolCallID: ap.ToolCallID, Name: ap.ToolName, Content: content, IsError: isErr,
	}})
	return ap, errors.Join(eventErr, err)
}

// Cancel 取消运行。
//
//   - 本实例上执行中的运行立即中断；挂起中的运行直接置为 cancelled；
//   - 其他实例上执行中的运行（含子运行）：写入取消请求后返回，由执行方在下一次续租时发现
//     并停止，最多延迟 LeaseConfig.Interval。存储不支持租约时返回 ErrRunNotLocal。
//
// 返回 nil 不代表运行已经停止，也可能恰好先完成；以事件流中的结束事件为准。执行方已失联的
// 运行没有人响应取消，由 RecoverInterrupted 处理。
func (e *Engine) Cancel(ctx context.Context, runID string) error {
	var err error
	for range 3 { // 状态可能在读取之后改变（挂起、恢复或完成）
		if err = e.cancelOnce(ctx, runID); !errors.Is(err, run.ErrVersionConflict) {
			return err
		}
	}
	return err
}

func (e *Engine) cancelOnce(ctx context.Context, runID string) error {
	e.mu.Lock()
	a, ok := e.active[runID]
	e.mu.Unlock()
	if ok {
		a.cancel()
		return nil
	}
	stores := e.cfg.Stores
	r, err := stores.Runs.Get(ctx, runID)
	if err != nil {
		return err
	}
	switch {
	case r.Status.Terminal():
		return ErrRunFinished
	case r.Status != run.StatusWaiting:
		l := leaser(stores)
		if l == nil {
			return ErrRunNotLocal
		}
		if err := l.RequestCancel(ctx, runID); !errors.Is(err, run.ErrLeaseLost) {
			return err
		}
		return ErrRunNotLocal // 由不支持租约的版本创建
	}
	if err := updateRun(ctx, stores.Runs, r, func(r *run.Run) error {
		return r.TransitionTo(run.StatusCancelled, time.Now())
	}); err != nil {
		return err
	}
	clearSessionWaiting(ctx, stores.Sessions, r.SessionID, r.ID)
	principal, _ := e.cfg.Codec.Decode(r.Principal)
	own, total := checkpointUsage(r.Checkpoint)
	_, err = emitFinal(ctx, e.projector(stores, r.ID, principal), run.Event{Type: run.EventRunCancelled, Usage: own, TotalUsage: total})
	return err // 事件写不进去时运行仍已取消，返回 run.ErrEventStore
}
