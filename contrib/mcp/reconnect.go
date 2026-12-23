package mcp

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"math/rand/v2"
	"slices"
	"sync"
	"time"

	"github.com/modelcontextprotocol/go-sdk/jsonrpc"
	"github.com/modelcontextprotocol/go-sdk/mcp"

	agentkit "go.qbxhub.com/agentkit-go"
)

var (
	// ErrDisconnected 表示等待重连超时或 Connection 已关闭。返回它时，本次调用没有执行成功；
	// 写入类调用一定没有发送过。
	ErrDisconnected = errors.New("mcp: not connected to server")
	// ErrResultUnknown 表示写入类调用发出后连接出错：服务端可能已执行，也可能没有。
	// 调用只发送过一次，不会自动重试。
	ErrResultUnknown = errors.New("mcp: connection failed after the call was sent; it may or may not have been executed, so verify the outcome before trying again")
	// ErrToolChanged 表示服务端不再提供该工具，或它的参数、操作类型与创建时不同。调用没有发送。
	ErrToolChanged = errors.New("mcp: tool was removed or changed on the server")
)

// SessionProvider 建立一个新会话，首次连接与每次重连时调用，不会并发调用。
//
// 每次都要新建 Transport（如新的 exec.Cmd）。ctx 在会话结束后才取消，可用于 exec.CommandContext。
// 返回的会话由 Connection 负责关闭，不要与其他代码共用。
type SessionProvider func(ctx context.Context) (*mcp.ClientSession, error)

// ReconnectOptions 控制桥接与重连行为。
type ReconnectOptions struct {
	Options
	// MinBackoff / MaxBackoff 是重连失败后的退避间隔（指数增长并加抖动），默认 500ms / 30s。
	MinBackoff time.Duration
	MaxBackoff time.Duration
	// ConnectTimeout 是单次重连（含列出工具）的时限，默认 30s。
	ConnectTimeout time.Duration
	// MaxWait 是工具调用每次等待连接可用的最长时间，默认 30s；< 0 表示不等待，断线期间立即失败。
	MaxWait time.Duration
	// OnChange 在重连后发现工具列表或定义变化时调用，只包含通过 Include 的工具。
	// 它在重连协程中执行，不要长时间阻塞，也不要在其中调用 Close。
	OnChange func(ToolChange)
}

// ToolChange 是重连前后工具的差异，均为 MCP 原始名称，按字母排序。
type ToolChange struct {
	// Added 是新出现的工具：不会自动启用。
	Added []string
	// Removed 是不再提供的工具：已创建的工具返回 ErrToolChanged。
	Removed []string
	// Changed 是参数或操作类型变化的工具：已创建的工具返回 ErrToolChanged。
	Changed []string
	// Described 是只有描述变化的工具：已创建的工具继续可用，沿用旧描述。
	Described []string
}

func (c ToolChange) empty() bool {
	return len(c.Added)+len(c.Removed)+len(c.Changed)+len(c.Described) == 0
}

// maxReadSends 是读取类调用的最多发送次数，避免导致服务端崩溃的调用被无限重试。
const maxReadSends = 3

// Connection 是断线后自动重连的 MCP 连接。
//
//   - 读取类工具（ActionRead）遇到连接错误时自动重试；其余工具发送前先用 ping 确认连接可用，
//     一旦发出就不重试，断线时返回 ErrResultUnknown；
//   - 重连后工具有变化时调用 OnChange。要采用新的工具，用 Tools 重新取得并重建 Agent。
type Connection struct {
	provider SessionProvider
	opts     ReconnectOptions
	base     context.Context // 保留创建时 ctx 的值，不随其取消
	stop     context.CancelFunc
	stopped  <-chan struct{}
	exited   chan struct{} // 重连协程已退出

	mu      sync.Mutex
	cur     *link
	changed chan struct{} // 换上新会话时关闭并替换
	lastErr error         // 最近一次断线或重连失败的原因
}

// link 是一个会话及其工具列表。
type link struct {
	session *mcp.ClientSession
	tools   map[string]*tool // 按 MCP 原始名称
	cancel  context.CancelFunc
	since   time.Time

	once sync.Once
	dead chan struct{}
}

func (l *link) kill() { l.once.Do(func() { close(l.dead) }) }

func (l *link) close() error {
	err := l.session.Close() // 等待进行中的调用结束
	l.cancel()
	return err
}

// Connect 建立首个会话并列出工具，失败时直接返回错误，不重试。ctx 只限制首次连接。
// 用完后调用 Close。
func Connect(ctx context.Context, provider SessionProvider, opts ReconnectOptions) (*Connection, error) {
	if provider == nil {
		return nil, errors.New("mcp: session provider is nil")
	}
	def := func(d *time.Duration, v time.Duration) {
		if *d == 0 {
			*d = v
		}
	}
	def(&opts.MinBackoff, 500*time.Millisecond)
	def(&opts.MaxBackoff, 30*time.Second)
	def(&opts.ConnectTimeout, 30*time.Second)
	def(&opts.MaxWait, 30*time.Second)
	if opts.MinBackoff < 0 || opts.MaxBackoff < opts.MinBackoff || opts.ConnectTimeout < 0 {
		return nil, errors.New("mcp: invalid reconnect options")
	}
	base := context.WithoutCancel(ctx)
	stopCtx, stop := context.WithCancel(base)
	c := &Connection{provider: provider, opts: opts, base: base, stop: stop, stopped: stopCtx.Done(),
		exited: make(chan struct{}), changed: make(chan struct{})}
	l, err := c.dial(ctx)
	if err != nil {
		stop()
		return nil, err
	}
	c.cur = l
	go c.maintain(stopCtx, l)
	return c, nil
}

// Tools 返回当前会话的工具，按名称排序。断线期间返回断线前的列表。
func (c *Connection) Tools() []agentkit.Tool {
	c.mu.Lock()
	defer c.mu.Unlock()
	out := make([]agentkit.Tool, 0, len(c.cur.tools))
	for _, name := range sortedNames(c.cur.tools) {
		out = append(out, c.cur.tools[name])
	}
	return out
}

// Close 停止重连并关闭会话，等待进行中的调用结束。之后的调用返回 ErrDisconnected。
func (c *Connection) Close() error {
	c.stop()
	<-c.exited
	c.mu.Lock()
	l := c.cur
	c.mu.Unlock()
	select {
	case <-l.dead: // 已断开，由重连协程关闭
		return nil
	default:
	}
	l.kill()
	return l.close()
}

// dial 建立会话并列出工具。ctx 只限制建立过程，会话的 ctx 在会话关闭时才取消。
func (c *Connection) dial(ctx context.Context) (*link, error) {
	sctx, cancel := context.WithCancel(c.base)
	detach := context.AfterFunc(ctx, cancel)
	session, err := c.provider(sctx)
	if err == nil && session == nil {
		err = errors.New("provider returned a nil session")
	}
	if err != nil {
		cancel()
		return nil, fmt.Errorf("mcp: connect: %w", err)
	}
	l := &link{session: session, tools: map[string]*tool{}, cancel: cancel, since: time.Now(), dead: make(chan struct{})}
	list, err := listTools(sctx, session, c.opts.Options)
	if err == nil && !detach() {
		err = fmt.Errorf("mcp: connect: %w", context.Cause(ctx))
	}
	if err != nil {
		go l.close()
		return nil, err
	}
	for _, t := range list {
		t.conn = c
		l.tools[t.name] = t
	}
	go func() {
		_ = session.Wait()
		l.kill()
	}()
	return l, nil
}

// maintain 等待会话断开并重连，直到 Close。
func (c *Connection) maintain(ctx context.Context, l *link) {
	defer close(c.exited)
	failures := 0
	for {
		select {
		case <-ctx.Done():
			return
		case <-l.dead:
		}
		go l.close() // 其他进行中的调用可能仍会返回，不等待
		// 刚连上又断开的会话不重置退避，避免服务端反复崩溃时频繁重连。
		if time.Since(l.since) >= c.opts.MaxBackoff {
			failures = 0
		}
		var next *link
		for next == nil {
			if !sleep(ctx, c.backoff(failures)) {
				return
			}
			failures++
			dctx, cancel := context.WithTimeout(ctx, c.opts.ConnectTimeout)
			var err error
			next, err = c.dial(dctx)
			cancel()
			if err != nil {
				c.fail(err)
			}
		}
		change := diff(l.tools, next.tools)
		c.mu.Lock()
		c.cur, l = next, next
		close(c.changed)
		c.changed = make(chan struct{})
		c.mu.Unlock()
		if c.opts.OnChange != nil && !change.empty() {
			c.opts.OnChange(change)
		}
	}
}

// backoff 返回第 n 次失败后的等待时间：首次立即重连，之后指数增长，取 50%～100% 的随机值。
func (c *Connection) backoff(n int) time.Duration {
	if n == 0 {
		return 0
	}
	d := c.opts.MinBackoff
	for ; n > 1 && d < c.opts.MaxBackoff; n-- {
		d *= 2
	}
	d = min(d, c.opts.MaxBackoff)
	return d/2 + rand.N(d/2+1)
}

func (c *Connection) fail(err error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.lastErr = err
}

// acquire 返回可用的会话，断线时最多等到 deadline。
func (c *Connection) acquire(ctx context.Context, deadline time.Time) (*link, error) {
	var timeout <-chan time.Time
	for {
		c.mu.Lock()
		l, changed := c.cur, c.changed
		c.mu.Unlock()
		alive := true
		select {
		case <-l.dead:
			alive = false
		case <-c.stopped:
			return nil, fmt.Errorf("%w: connection is closed", ErrDisconnected)
		default:
		}
		if alive {
			return l, nil
		}
		if timeout == nil {
			t := time.NewTimer(time.Until(deadline))
			defer t.Stop()
			timeout = t.C
		}
		select {
		case <-changed:
		case <-c.stopped:
		case <-ctx.Done():
			return nil, ctx.Err()
		case <-timeout:
			c.mu.Lock()
			last := c.lastErr // 取最近一次的原因
			c.mu.Unlock()
			if last != nil {
				return nil, fmt.Errorf("%w: %v", ErrDisconnected, last)
			}
			return nil, ErrDisconnected
		}
	}
}

// ready 返回可用的会话，最多等待 MaxWait。probe 为 true 时先用 ping 确认服务端可达：
// 连接刚断开时本端可能还没有察觉，直接发送写入类调用会无谓地得到 ErrResultUnknown。
func (c *Connection) ready(ctx context.Context, probe bool) (*link, error) {
	deadline := time.Now().Add(c.opts.MaxWait)
	for n := 1; ; n++ {
		l, err := c.acquire(ctx, deadline)
		if err != nil || !probe {
			return l, err
		}
		limit := time.Until(deadline)
		if c.opts.MaxWait < 0 { // 不等待重连，但仍要给 ping 应答的时间
			limit = c.opts.ConnectTimeout
		}
		pctx, cancel := context.WithTimeout(ctx, limit)
		err = l.session.Ping(pctx, nil)
		expired := pctx.Err() != nil
		cancel()
		broken, transient := false, false
		if err != nil {
			broken, transient = classify(err)
		}
		switch {
		case ctx.Err() != nil:
			return nil, ctx.Err()
		case !broken: // 收到应答，即使是“不支持 ping”也说明连接可用
			return l, nil
		}
		c.fail(err)
		if !transient {
			l.kill() // 会话已失效，或 ping 没有应答
		}
		if expired || !time.Now().Before(deadline) {
			return nil, fmt.Errorf("%w: %v", ErrDisconnected, err)
		}
		if transient && !sleep(ctx, min(c.backoff(n), time.Until(deadline))) {
			return nil, ctx.Err()
		}
	}
}

// call 发送一次工具调用。只有读取类工具会在连接出错后重试。
func (c *Connection) call(ctx context.Context, t *tool, args json.RawMessage) (*mcp.CallToolResult, error) {
	read := t.kind == agentkit.ActionRead
	for sent := 1; ; sent++ {
		l, err := c.ready(ctx, !read || sent > 1)
		if err != nil {
			return nil, err
		}
		if now := l.tools[t.name]; now == nil || !t.same(now) {
			return nil, ErrToolChanged
		}
		res, err := l.session.CallTool(ctx, &mcp.CallToolParams{Name: t.name, Arguments: args})
		if err == nil || ctx.Err() != nil {
			return res, err
		}
		broken, transient := classify(err)
		if !broken {
			return nil, err
		}
		c.fail(err)
		if !transient {
			l.kill()
		}
		if !read {
			return nil, fmt.Errorf("%w (%v)", ErrResultUnknown, err)
		}
		if sent == maxReadSends {
			return nil, err
		}
	}
}

// classify 区分服务端的正常错误应答与连接错误。transient 表示会话本身仍可用
// （如网关返回 502），SDK 用固定的错误码标记这一类，但没有导出对应的变量。
func classify(err error) (broken, transient bool) {
	if errors.Is(err, mcp.ErrConnectionClosed) {
		return true, false
	}
	var we *jsonrpc.Error
	if errors.As(err, &we) {
		rejected := we.Code == -32005 && we.Message == "rejected by transport"
		return rejected, rejected
	}
	return true, false
}

// same 报告两个定义是否可以互换：参数与操作类型都相同。
func (t *tool) same(o *tool) bool {
	return t.kind == o.kind && string(t.spec.Parameters) == string(o.spec.Parameters)
}

func diff(before, after map[string]*tool) ToolChange {
	var c ToolChange
	for _, name := range sortedNames(before) {
		old, now := before[name], after[name]
		switch {
		case now == nil:
			c.Removed = append(c.Removed, name)
		case !old.same(now):
			c.Changed = append(c.Changed, name)
		case old.spec.Description != now.spec.Description:
			c.Described = append(c.Described, name)
		}
	}
	for _, name := range sortedNames(after) {
		if before[name] == nil {
			c.Added = append(c.Added, name)
		}
	}
	return c
}

func sortedNames(m map[string]*tool) []string {
	names := make([]string, 0, len(m))
	for n := range m {
		names = append(names, n)
	}
	slices.Sort(names)
	return names
}

// sleep 等待 d，ctx 先结束时返回 false。
func sleep(ctx context.Context, d time.Duration) bool {
	if d <= 0 {
		return ctx.Err() == nil
	}
	t := time.NewTimer(d)
	defer t.Stop()
	select {
	case <-t.C:
		return true
	case <-ctx.Done():
		return false
	}
}
