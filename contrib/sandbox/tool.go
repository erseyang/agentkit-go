package sandbox

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"time"
	"unicode/utf8"

	agentkit "go.qbxhub.com/agentkit-go"
)

// 默认参数。
const (
	DefaultName           = "python"
	DefaultTimeout        = 60 * time.Second
	DefaultMaxOutputBytes = 8 << 10
)

// Config 是沙箱工具配置。
type Config struct {
	Client *Client
	// Name / Description 覆盖默认工具名与描述。
	Name        string
	Description string
	// Timeout 是单次执行超时（同时传给服务端）。
	Timeout time.Duration
	// MaxOutputBytes 是返回给模型的 stdout / stderr 上限（各自保留尾部）。
	MaxOutputBytes int
	// Kind 默认为只读：沙箱断网、无凭证，代码无法改变业务数据。
	Kind agentkit.ActionKind
	// Snapshots 为空时使用进程内存储。
	Snapshots SnapshotStore
	// OnError 接收后台快照 / 释放失败（可选）。
	OnError func(err error)
}

// Input 是工具参数。
type Input struct {
	Code  string `json:"code" desc:"要执行的 Python 代码；同一会话内变量与文件会保留。用 print 输出需要的结果。"`
	Files []File `json:"files,omitempty" desc:"需要读取的输入文件（预签名 URL，如 sql 查询导出的 export_url）"`
}

// Output 是返回给模型的执行结果。
type Output struct {
	Stdout   string       `json:"stdout,omitempty"`
	Stderr   string       `json:"stderr,omitempty"`
	ExitCode int          `json:"exit_code"`
	Files    []OutputFile `json:"files,omitempty"`
	Restored bool         `json:"restored,omitempty"` // 本次执行前从快照恢复了工作区
}

// Tool 是沙箱工具，同时实现 agentkit.Observer 以跟随运行生命周期管理沙箱会话：
//
//	sb, _ := sandbox.New(sandbox.Config{Client: &sandbox.Client{BaseURL: url}})
//	agentkit.New("analyst", agentkit.WithTools(sb.Tool()), agentkit.WithObserver(sb))
type Tool struct {
	cfg  Config
	tool agentkit.Tool

	mu       sync.Mutex
	sessions map[string]*session // runID → 会话
}

type session struct {
	mu sync.Mutex // 同一运行内的执行串行化
	id string
}

var _ agentkit.Observer = (*Tool)(nil)

// New 创建沙箱工具。
func New(cfg Config) (*Tool, error) {
	if cfg.Client == nil || cfg.Client.BaseURL == "" {
		return nil, errors.New("sandbox: Client with BaseURL is required")
	}
	if cfg.Name == "" {
		cfg.Name = DefaultName
	}
	if cfg.Timeout <= 0 {
		cfg.Timeout = DefaultTimeout
	}
	if cfg.MaxOutputBytes <= 0 {
		cfg.MaxOutputBytes = DefaultMaxOutputBytes
	}
	if cfg.Kind == "" {
		cfg.Kind = agentkit.ActionRead
	}
	if cfg.Snapshots == nil {
		cfg.Snapshots = &memorySnapshots{m: map[string]string{}}
	}
	if cfg.Description == "" {
		cfg.Description = fmt.Sprintf("在隔离的 Python 沙箱中执行代码做数据分析（pandas 等），无网络、单次超时 %s。"+
			"同一任务内多次调用共享变量与工作区文件；输入数据通过 files 传入预签名 URL。", cfg.Timeout)
	}
	t := &Tool{cfg: cfg, sessions: map[string]*session{}}
	t.tool = agentkit.NewTool(cfg.Name, cfg.Description, t.execute, agentkit.WithActionKind(cfg.Kind), agentkit.Untrusted())
	return t, nil
}

// Tool 返回挂载到 Agent 的工具。
func (t *Tool) Tool() agentkit.Tool { return t.tool }

func (t *Tool) execute(ctx context.Context, in Input) (*Output, error) {
	info, ok := agentkit.CallInfoFrom(ctx)
	if !ok || info.RunID == "" {
		return nil, errors.New("sandbox: missing run context")
	}
	s := t.session(info.RunID)
	s.mu.Lock()
	defer s.mu.Unlock()

	out := &Output{}
	if s.id == "" {
		snap, err := t.cfg.Snapshots.Get(ctx, info.RunID)
		if err != nil {
			return nil, err
		}
		id, err := t.cfg.Client.CreateSession(ctx, snap)
		if errors.Is(err, ErrSnapshotNotFound) {
			// 快照已过期：新开空白会话，并告知模型之前的变量已丢失。
			snap = ""
			id, err = t.cfg.Client.CreateSession(ctx, "")
			out.Stderr = "[sandbox] 之前的工作区快照已失效，变量与文件需要重新生成。\n"
		}
		if err != nil {
			return nil, err
		}
		s.id, out.Restored = id, snap != ""
	}

	ctx, cancel := context.WithTimeout(ctx, t.cfg.Timeout+5*time.Second) // 给服务端留出自行超时的余量
	defer cancel()
	res, err := t.cfg.Client.Execute(ctx, s.id, ExecRequest{Code: in.Code, Files: in.Files, TimeoutMS: timeoutMS(t.cfg.Timeout)})
	if err != nil {
		return nil, err
	}
	if res.Error != "" {
		return nil, fmt.Errorf("sandbox: %s", res.Error)
	}
	out.Stdout = tail(res.Stdout, t.cfg.MaxOutputBytes)
	out.Stderr += tail(res.Stderr, t.cfg.MaxOutputBytes)
	out.ExitCode, out.Files = res.ExitCode, res.Files
	return out, nil
}

func (t *Tool) session(runID string) *session {
	t.mu.Lock()
	defer t.mu.Unlock()
	s, ok := t.sessions[runID]
	if !ok {
		s = &session{}
		t.sessions[runID] = s
	}
	return s
}

// OnEvent 实现 agentkit.Observer：挂起时快照并释放，结束时释放并清理快照。
func (t *Tool) OnEvent(ctx context.Context, ev agentkit.StreamEvent) {
	switch ev.Type {
	case agentkit.EventRunWaiting:
		t.release(ctx, ev.RunID, true)
	case agentkit.EventRunCompleted, agentkit.EventRunFailed, agentkit.EventRunCancelled, agentkit.EventRunExpired:
		t.release(ctx, ev.RunID, false)
	}
}

func (t *Tool) release(ctx context.Context, runID string, snapshot bool) {
	t.mu.Lock()
	s, ok := t.sessions[runID]
	delete(t.sessions, runID)
	t.mu.Unlock()
	report := func(err error) {
		if err != nil && t.cfg.OnError != nil {
			t.cfg.OnError(err)
		}
	}
	if !snapshot {
		report(t.cfg.Snapshots.Delete(ctx, runID))
	}
	if !ok {
		return
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.id == "" {
		return
	}
	if snapshot {
		snap, err := t.cfg.Client.Snapshot(ctx, s.id)
		if err != nil {
			report(err)
		} else {
			report(t.cfg.Snapshots.Put(ctx, runID, snap))
		}
	}
	report(t.cfg.Client.Close(ctx, s.id))
	s.id = ""
}

// tail 保留文本尾部（错误信息通常在末尾）。
func tail(s string, max int) string {
	if len(s) <= max {
		return s
	}
	cut := len(s) - max
	for cut < len(s) && !utf8.RuneStart(s[cut]) {
		cut++
	}
	return fmt.Sprintf("…[前 %d 字节已省略]\n%s", cut, s[cut:])
}

type memorySnapshots struct {
	mu sync.Mutex
	m  map[string]string
}

func (m *memorySnapshots) Put(_ context.Context, runID, id string) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.m[runID] = id
	return nil
}

func (m *memorySnapshots) Get(_ context.Context, runID string) (string, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.m[runID], nil
}

func (m *memorySnapshots) Delete(_ context.Context, runID string) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	delete(m.m, runID)
	return nil
}
