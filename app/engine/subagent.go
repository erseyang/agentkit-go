package engine

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"regexp"
	"slices"
	"strconv"
	"time"

	"go.qbxhub.com/agentkit-go/app/projection"
	"go.qbxhub.com/agentkit-go/app/runner"
	"go.qbxhub.com/agentkit-go/core/capability"
	"go.qbxhub.com/agentkit-go/core/conversation"
	"go.qbxhub.com/agentkit-go/core/run"
)

// subAgentTool 把一个 Engine 挂成父 Agent 的工具（主从委托）。
//
// 子 Agent 拥有独立上下文：它只看到任务说明，内部多轮工具调用不进入父会话历史，
// 只把最终结论作为工具结果返回。子运行与父运行共享预算、发起人身份与存储，
// 其审批与引用事件会转发到根运行的事件流，进度事件按配置转发。
type subAgentTool struct {
	child *Engine
	spec  capability.ToolSpec
	kind  capability.ActionKind
}

var (
	_ capability.Tool    = (*subAgentTool)(nil)
	_ capability.Resumer = (*subAgentTool)(nil)
)

var subAgentParams = json.RawMessage(`{"type":"object","properties":{"task":{"type":"string","description":"交给该专家的完整任务说明。它看不到主对话历史，请写清必要的上下文与期望输出。"}},"required":["task"],"additionalProperties":false}`)

// AsTool 把 Engine 包装为工具。name 为空时使用 Agent 名称。
// 工具的 ActionKind 取子 Agent 全部工具中风险最高的一级。
func (e *Engine) AsTool(name, description string) capability.Tool {
	if name == "" {
		name = e.name
	}
	kind := capability.ActionRead
	for _, t := range e.cfg.Runner.Tools() {
		switch t.Kind() {
		case capability.ActionDestructive:
			kind = capability.ActionDestructive
		case capability.ActionWrite:
			if kind == capability.ActionRead {
				kind = capability.ActionWrite
			}
		}
	}
	return &subAgentTool{
		child: e,
		spec:  capability.ToolSpec{Name: name, Description: description, Parameters: subAgentParams},
		kind:  kind,
	}
}

func (t *subAgentTool) Spec() capability.ToolSpec   { return t.spec }
func (t *subAgentTool) Kind() capability.ActionKind { return t.kind }

// Call 实现 capability.Tool：在当前协程内同步执行一次子运行。
func (t *subAgentTool) Call(ctx context.Context, args json.RawMessage) (capability.ToolResponse, error) {
	var in struct {
		Task string `json:"task"`
	}
	if err := json.Unmarshal(args, &in); err != nil {
		return capability.ToolResponse{}, fmt.Errorf("invalid arguments: %w", err)
	}
	e := t.child
	parent := parentFrom(ctx)
	if parent == nil {
		// 不在 Engine 管理的运行中（如直接调用）：以子 Agent 自己的存储独立运行。
		blob, _ := e.cfg.Codec.Encode(run.Principal{})
		parent = &parentInfo{stores: e.cfg.Stores, blob: blob, budget: run.NewCallBudget(e.cfg.Runner.Config().Budget), refs: run.NewRefTable(nil), usage: newUsageMeter(conversation.Usage{}), leaseCfg: e.cfg.Lease}
	}
	x, err := e.newChild(ctx, parent)
	if err != nil {
		return capability.ToolResponse{}, err
	}
	ctx, stop := x.lease.hold(ctx)
	defer stop()
	x.emit(ctx, run.Event{Type: run.EventRunStarted})
	out := x.execute(ctx, runner.Request{Messages: []conversation.Message{conversation.NewText(conversation.RoleUser, in.Task)}})
	return x.toolResponse(ctx, out)
}

// ResumePending 实现 capability.Resumer：父运行恢复时继续挂起的子运行。
func (t *subAgentTool) ResumePending(ctx context.Context, p capability.Pending) (capability.ToolResponse, error) {
	parent := parentFrom(ctx)
	if parent == nil {
		return capability.ToolResponse{}, errors.New("engine: sub-agent resume requires a parent run")
	}
	x, cp, err := t.child.prepareResume(ctx, parent.stores, p.ChildRunID, parent)
	switch {
	case errors.Is(err, ErrApprovalsPending):
		return capability.ToolResponse{Pending: &p}, nil
	case errors.Is(err, ErrRunExpired):
		return capability.ToolResponse{Content: `{"status":"expired","note":"子任务等待的审批全部过期，未执行"}`}, nil
	case err != nil:
		return capability.ToolResponse{}, err
	}
	ctx, stop := x.lease.hold(ctx)
	defer stop()
	return x.toolResponse(ctx, x.continueFrom(ctx, cp))
}

func (e *Engine) newChild(ctx context.Context, parent *parentInfo) (*execution, error) {
	id := runner.NewID()
	root := parent.rootID
	if root == "" {
		root = id
	}
	now := time.Now()
	r := &run.Run{
		ID: id, ParentID: parent.runID, RootID: root, AgentName: e.name,
		Status: run.StatusRunning, Principal: parent.blob, CreatedAt: now, UpdatedAt: now,
	}
	lease, err := createRun(ctx, parent.stores, r, parent.leaseCfg)
	if err != nil {
		return nil, err
	}
	x := &execution{
		e: e, stores: parent.stores, run: r, principal: parent.principal, budget: parent.budget, refs: parent.refs,
		chain: parent.chain, proj: e.projector(parent.stores, id, parent.principal), release: func() {},
		hook:  e.cfg.BeforeResume,
		lease: lease, leaseCfg: parent.leaseCfg, rootToken: parent.rootToken, progress: parent.progress,
		children: newUsageMeter(conversation.Usage{}), parentUsage: parent.usage,
	}
	x.proj.Token = lease.token()
	if x.hook == nil {
		x.hook = parent.hook
	}
	if root != id {
		x.forward = e.forwarder(parent.stores, root, x.rootToken)
	} else {
		x.rootToken = lease.token()
	}
	return x, nil
}

var citationMark = regexp.MustCompile(`\[(\d{1,6})\]`)

// citedAnswer 在子 Agent 的回复引用了 [编号] 时，告诉父 Agent 这些编号可以直接沿用。
func citedAnswer(text string, table *run.RefTable) string {
	refs := table.Refs()
	for _, m := range citationMark.FindAllStringSubmatch(text, -1) {
		n, _ := strconv.Atoi(m[1])
		if slices.ContainsFunc(refs, func(r run.RetrievedRef) bool { return r.Index == n }) {
			return text + "\n\n[系统说明] 以上 [编号] 是本轮问答统一的引用编号，转述相关内容时请原样保留。"
		}
	}
	return text
}

// toolResponse 持久化子运行结局，并转换为父运行看到的工具结果。
func (x *execution) toolResponse(ctx context.Context, out runner.Outcome) (capability.ToolResponse, error) {
	out = x.finish(ctx, out)
	switch out.Status {
	case run.StatusCompleted:
		return capability.ToolResponse{Content: citedAnswer(out.Message.Text(), x.refs)}, nil
	case run.StatusWaiting:
		b, _ := json.Marshal(map[string]any{
			"status":       "pending_approval",
			"agent":        x.e.name,
			"approval_ids": out.Checkpoint.Awaiting,
			"partial":      out.Message.Text(),
			"note":         "子任务需要人工审批后才能完成。若后续步骤依赖它，请调用 " + runner.WaitToolName + "。",
		})
		return capability.ToolResponse{
			Content: string(b),
			Pending: &capability.Pending{ApprovalIDs: out.Checkpoint.Awaiting, ChildRunID: x.run.ID},
		}, nil
	}
	return capability.ToolResponse{}, fmt.Errorf("sub-agent %s failed: %w", x.e.name, out.Err)
}

// forwarder 把子运行的事件写入根运行事件流（不重复审计与观测）。
func (e *Engine) forwarder(stores Stores, rootID string, token int64) *projection.Projector {
	return &projection.Projector{Sink: stores.Events, RunID: rootID, Agent: e.name, Token: token}
}

// find 在本 Engine 及其子 Agent 树中按名称查找 Engine，并返回对它生效的 BeforeResume
// （路径上离它最近的一个）。
func (e *Engine) find(name string) (*Engine, BeforeResumeFunc) {
	seen := map[*Engine]bool{}
	var walk func(cur *Engine, hook BeforeResumeFunc) (*Engine, BeforeResumeFunc)
	walk = func(cur *Engine, hook BeforeResumeFunc) (*Engine, BeforeResumeFunc) {
		if seen[cur] {
			return nil, nil
		}
		seen[cur] = true
		if cur.cfg.BeforeResume != nil {
			hook = cur.cfg.BeforeResume
		}
		if cur.name == name {
			return cur, hook
		}
		for _, t := range cur.cfg.Runner.Tools() {
			if st, ok := t.(*subAgentTool); ok {
				if found, h := walk(st.child, hook); found != nil {
					return found, h
				}
			}
		}
		return nil, nil
	}
	return walk(e, nil)
}
