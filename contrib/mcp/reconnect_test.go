package mcp_test

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/modelcontextprotocol/go-sdk/mcp"

	agentkit "go.qbxhub.com/agentkit-go"
	"go.qbxhub.com/agentkit-go/agenttest"
	agentmcp "go.qbxhub.com/agentkit-go/contrib/mcp"
)

// fakeServer 是可以断开、停机与更换工具的 MCP 服务端，经 net.Pipe 连接。
type fakeServer struct {
	mu    sync.Mutex
	down  bool
	tools []*mcp.Tool
	conn  net.Conn

	dials, reads, writes atomic.Int32
	dropRead, dropWrite  atomic.Int32 // 还需在执行中断开的次数
}

func schemaOf(prop string) map[string]any {
	return map[string]any{"type": "object", "properties": map[string]any{prop: map[string]any{"type": "string"}}}
}

func readTool(name, prop string) *mcp.Tool {
	return &mcp.Tool{Name: name, InputSchema: schemaOf(prop), Annotations: &mcp.ToolAnnotations{ReadOnlyHint: true}}
}

func writeTool(name string) *mcp.Tool { return &mcp.Tool{Name: name, InputSchema: schemaOf("q")} }

func newFake() *fakeServer {
	return &fakeServer{tools: []*mcp.Tool{readTool("read", "q"), writeTool("write")}}
}

func (f *fakeServer) set(down bool, tools ...*mcp.Tool) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.down = down
	if len(tools) > 0 {
		f.tools = tools
	}
}

func (f *fakeServer) drop() {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.conn.Close()
}

func (f *fakeServer) handle(_ context.Context, req *mcp.CallToolRequest) (*mcp.CallToolResult, error) {
	count, drop := &f.writes, &f.dropWrite
	if strings.HasPrefix(req.Params.Name, "read") {
		count, drop = &f.reads, &f.dropRead
	}
	n := count.Add(1)
	if drop.Load() > 0 {
		drop.Add(-1)
		f.drop()
	}
	if req.Params.Name == "read_fail" {
		return nil, errors.New("boom")
	}
	return &mcp.CallToolResult{Content: []mcp.Content{&mcp.TextContent{Text: fmt.Sprint("ok", n)}}}, nil
}

func (f *fakeServer) dial(ctx context.Context) (*mcp.ClientSession, error) {
	f.dials.Add(1)
	f.mu.Lock()
	if f.down {
		f.mu.Unlock()
		return nil, errors.New("server is down")
	}
	srv := mcp.NewServer(&mcp.Implementation{Name: "fake"}, nil)
	for _, t := range f.tools {
		srv.AddTool(t, f.handle)
	}
	sc, cc := net.Pipe()
	f.conn = sc
	f.mu.Unlock()
	if _, err := srv.Connect(ctx, &mcp.IOTransport{Reader: sc, Writer: sc}, nil); err != nil {
		return nil, err
	}
	return mcp.NewClient(&mcp.Implementation{Name: "test"}, nil).Connect(ctx, &mcp.IOTransport{Reader: cc, Writer: cc}, nil)
}

func open(t *testing.T, f *fakeServer, opts agentmcp.ReconnectOptions) *agentmcp.Connection {
	t.Helper()
	if opts.MinBackoff == 0 {
		opts.MinBackoff, opts.MaxBackoff = 2*time.Millisecond, 20*time.Millisecond
	}
	// 首次连接的 ctx 结束后，会话仍须可用。
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	c, err := agentmcp.Connect(ctx, f.dial, opts)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { c.Close() })
	return c
}

func byName(c *agentmcp.Connection) map[string]agentkit.Tool {
	m := map[string]agentkit.Tool{}
	for _, t := range c.Tools() {
		m[t.Spec().Name] = t
	}
	return m
}

func callTool(tl agentkit.Tool) (string, error) {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	r, err := tl.Call(ctx, []byte(`{}`))
	return r.Content, err
}

// 服务端停机后重启：读取类调用等到重连后成功，写入类在断线期间等待、只发送一次。
func TestReconnectAfterRestart(t *testing.T) {
	f := newFake()
	tools := byName(open(t, f, agentmcp.ReconnectOptions{}))
	for _, name := range []string{"read", "write"} {
		f.set(true)
		f.drop()
		time.AfterFunc(30*time.Millisecond, func() { f.set(false) })
		if got, err := callTool(tools[name]); err != nil || got != "ok1" {
			t.Fatalf("%s: %q %v", name, got, err)
		}
	}
	if f.dials.Load() < 4 {
		t.Errorf("dials = %d, want retries while down", f.dials.Load())
	}
}

// 执行中断线：读取类自动重试；写入类返回结果未知且只发送一次，之后的调用恢复可用。
func TestDropDuringCall(t *testing.T) {
	f := newFake()
	tools := byName(open(t, f, agentmcp.ReconnectOptions{}))
	f.dropRead.Store(1)
	if got, err := callTool(tools["read"]); err != nil || got != "ok2" {
		t.Fatalf("read: %q %v", got, err)
	}
	f.dropWrite.Store(1)
	if _, err := callTool(tools["write"]); !errors.Is(err, agentmcp.ErrResultUnknown) {
		t.Fatalf("write: %v", err)
	}
	time.Sleep(50 * time.Millisecond) // 等重连完成，确认没有补发
	if n := f.writes.Load(); n != 1 {
		t.Fatalf("write sent %d times", n)
	}
	if got, err := callTool(tools["write"]); err != nil || got != "ok2" {
		t.Fatalf("write after reconnect: %q %v", got, err)
	}
	// 总是让服务端断开的读取调用不会无限重试。
	before := f.reads.Load()
	f.dropRead.Store(100)
	if _, err := callTool(tools["read"]); err == nil || errors.Is(err, agentmcp.ErrResultUnknown) {
		t.Fatalf("read: %v", err)
	}
	if n := f.reads.Load() - before; n != 3 {
		t.Errorf("read sent %d times, want 3", n)
	}
}

// 服务端返回的错误不是断线：不重试也不重连。
func TestServerErrorDoesNotReconnect(t *testing.T) {
	f := newFake()
	f.set(false, readTool("read_fail", "q"))
	c := open(t, f, agentmcp.ReconnectOptions{})
	if _, err := callTool(byName(c)["read_fail"]); err == nil || !strings.Contains(err.Error(), "boom") {
		t.Fatal(err)
	}
	time.Sleep(20 * time.Millisecond)
	if f.reads.Load() != 1 || f.dials.Load() != 1 {
		t.Errorf("reads = %d, dials = %d", f.reads.Load(), f.dials.Load())
	}
}

// 重连后工具变化：通知调用方；新工具不启用，变化的工具拒绝调用，未变的继续可用。
func TestToolChangesAfterReconnect(t *testing.T) {
	f := newFake()
	f.set(false, readTool("read", "q"), readTool("read_gone", "q"), readTool("read_args", "q"), readTool("read_kind", "q"), readTool("read_desc", "q"), readTool("hidden", "q"))
	got := make(chan agentmcp.ToolChange, 4)
	c := open(t, f, agentmcp.ReconnectOptions{OnChange: func(ch agentmcp.ToolChange) { got <- ch },
		Options: agentmcp.Options{Include: func(n string) bool { return n != "hidden" }}})
	old := byName(c)

	described := readTool("read_desc", "q")
	described.Description = "新描述"
	f.set(false, readTool("read", "q"), readTool("read_args", "other"), writeTool("read_kind"), described, writeTool("new"))
	f.drop()
	var ch agentmcp.ToolChange
	select {
	case ch = <-got:
	case <-time.After(5 * time.Second):
		t.Fatal("OnChange not called")
	}
	if s := fmt.Sprintf("%v", ch); s != "{[new] [read_gone] [read_args read_kind] [read_desc]}" {
		t.Errorf("change = %s", s)
	}
	for name, ok := range map[string]bool{"read": true, "read_desc": true, "read_gone": false, "read_args": false, "read_kind": false} {
		if _, err := callTool(old[name]); ok != (err == nil) || !ok && !errors.Is(err, agentmcp.ErrToolChanged) {
			t.Errorf("%s: %v", name, err)
		}
	}
	if n := f.writes.Load(); n != 0 || len(old) != 5 {
		t.Errorf("writes = %d, old tools = %d", n, len(old))
	}
	// 重新取得后采用新的定义。
	if _, err := callTool(byName(c)["new"]); err != nil {
		t.Error(err)
	}
	f.drop() // 没有变化时不通知
	if _, err := callTool(old["read"]); err != nil {
		t.Error(err)
	}
	if len(got) != 0 {
		t.Errorf("unexpected change %v", <-got)
	}
}

// 等待重连有上限；关闭后立即失败且不再重连。
func TestDisconnectedAndClosed(t *testing.T) {
	f := newFake()
	c := open(t, f, agentmcp.ReconnectOptions{MaxWait: 50 * time.Millisecond})
	tools := byName(c)
	f.set(true)
	f.drop()
	if _, err := callTool(tools["write"]); !errors.Is(err, agentmcp.ErrDisconnected) || !strings.Contains(err.Error(), "server is down") {
		t.Fatalf("err = %v", err)
	}
	if len(c.Tools()) != 2 {
		t.Errorf("tools while disconnected = %d", len(c.Tools()))
	}
	c.Close()
	c.Close()
	n := f.dials.Load()
	f.set(false)
	if _, err := callTool(tools["read"]); !errors.Is(err, agentmcp.ErrDisconnected) {
		t.Errorf("after close: %v", err)
	}
	time.Sleep(50 * time.Millisecond)
	if f.dials.Load() != n || f.writes.Load() != 0 {
		t.Errorf("dials = %d → %d, writes = %d", n, f.dials.Load(), f.writes.Load())
	}
	if _, err := agentmcp.Connect(context.Background(), func(context.Context) (*mcp.ClientSession, error) { return nil, nil }, agentmcp.ReconnectOptions{}); err == nil {
		t.Error("nil session must be rejected")
	}
}

// 写入类断线的错误会交给模型，说明结果未知。
func TestResultUnknownReachesModel(t *testing.T) {
	f := newFake()
	c := open(t, f, agentmcp.ReconnectOptions{})
	f.dropWrite.Store(1)
	llm := agenttest.NewMockScriptedLLM(agenttest.ToolReply(agenttest.Call("c1", "write", `{}`)), agenttest.TextReply("请核实"))
	ag, err := agentkit.New("a", agentkit.WithLLM(llm), agentkit.WithTools(c.Tools()...))
	if err != nil {
		t.Fatal(err)
	}
	if _, err := ag.Run(context.Background(), agentkit.RunRequest{Input: "写"}); err != nil {
		t.Fatal(err)
	}
	msgs := llm.Requests()[1].Messages
	if text := msgs[len(msgs)-1].Text(); !strings.Contains(text, "may or may not have been executed") {
		t.Errorf("model saw %s", text)
	}
}

// 真实 HTTP 服务端在同一地址重启（会话丢失）。
func TestReconnectHTTP(t *testing.T) {
	f := newFake()
	start := func(addr string) *http.Server {
		srv := mcp.NewServer(&mcp.Implementation{Name: "http"}, nil)
		for _, tl := range f.tools {
			srv.AddTool(tl, f.handle)
		}
		ln, err := net.Listen("tcp", addr)
		if err != nil {
			t.Fatal(err)
		}
		hs := &http.Server{Addr: ln.Addr().String(), Handler: mcp.NewStreamableHTTPHandler(func(*http.Request) *mcp.Server { return srv }, nil)}
		go hs.Serve(ln)
		return hs
	}
	hs := start("127.0.0.1:0")
	addr := hs.Addr
	tr := &http.Transport{}
	defer tr.CloseIdleConnections()
	c, err := agentmcp.Connect(context.Background(), func(ctx context.Context) (*mcp.ClientSession, error) {
		return mcp.NewClient(&mcp.Implementation{Name: "test"}, nil).
			Connect(ctx, &mcp.StreamableClientTransport{Endpoint: "http://" + addr, HTTPClient: &http.Client{Transport: tr}}, nil)
	}, agentmcp.ReconnectOptions{MinBackoff: 20 * time.Millisecond})
	if err != nil {
		t.Fatal(err)
	}
	tools := byName(c)
	if _, err := callTool(tools["read"]); err != nil {
		t.Fatal(err)
	}
	hs.Close()
	restarted := make(chan *http.Server, 1)
	time.AfterFunc(50*time.Millisecond, func() { restarted <- start(addr) })
	if got, err := callTool(tools["read"]); err != nil || got != "ok2" {
		t.Errorf("read after restart: %q %v", got, err)
	}
	if got, err := callTool(tools["write"]); err != nil || got != "ok1" {
		t.Errorf("write after reconnect: %q %v", got, err)
	}
	c.Close()
	(<-restarted).Close()
}

var _ io.Closer = (*agentmcp.Connection)(nil)
