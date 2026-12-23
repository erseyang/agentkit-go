// Package mcp 把 MCP（Model Context Protocol）服务端的工具桥接为 agentkit 工具。
//
// MCP 工具与本地工具走同一条链路：按发起人权限过滤（CanUse）、参数 Schema 校验、
// PolicyEngine 风控与审批、共享预算、审计。结果默认标记为不可信数据。
//
//	session, _ := mcp.NewClient(&mcp.Implementation{Name: "my-agent"}, nil).
//		Connect(ctx, &mcp.CommandTransport{Command: exec.Command("my-mcp-server")}, nil)
//	tools, _ := agentmcp.Tools(ctx, session, agentmcp.Options{Prefix: "github_"})
//	agent, _ := agentkit.New("assistant", agentkit.WithTools(tools...))
//
// Tools 固定使用传入的会话，断开后工具会一直失败。长期运行的服务请用 Connect，断线后自动重连。
package mcp

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"strings"

	"github.com/modelcontextprotocol/go-sdk/mcp"

	agentkit "go.qbxhub.com/agentkit-go"
)

// Options 控制桥接行为。
type Options struct {
	// Prefix 加在工具名前，避免多个 MCP 服务端或本地工具重名（如 "github_"）。
	Prefix string
	// Include 过滤要暴露的工具（按 MCP 原始名称）；为空表示全部。
	Include func(name string) bool
	// Kind 决定工具的操作类型（影响风控与审批）。为空时按 MCP 注解推断：
	// readOnlyHint → 读；destructiveHint 为 false → 写；其余（含未声明）→ 破坏性。
	Kind func(t *mcp.Tool) agentkit.ActionKind
	// Trusted 为 true 时不把结果标记为不可信数据。
	Trusted bool
}

// Tools 列出会话中的全部工具（自动翻页）并转换为 agentkit 工具。
// 工具固定使用该会话，不会重连；需要重连时用 Connect。
func Tools(ctx context.Context, session *mcp.ClientSession, opts Options) ([]agentkit.Tool, error) {
	if session == nil {
		return nil, errors.New("mcp: session is nil")
	}
	list, err := listTools(ctx, session, opts)
	if err != nil {
		return nil, err
	}
	out := make([]agentkit.Tool, len(list))
	for i, t := range list {
		out[i] = t
	}
	return out, nil
}

func listTools(ctx context.Context, session *mcp.ClientSession, opts Options) ([]*tool, error) {
	var out []*tool
	for t, err := range session.Tools(ctx, nil) {
		if err != nil {
			return nil, fmt.Errorf("mcp: list tools: %w", err)
		}
		if opts.Include != nil && !opts.Include(t.Name) {
			continue
		}
		tool, err := newTool(session, t, opts)
		if err != nil {
			return nil, err
		}
		out = append(out, tool)
	}
	return out, nil
}

type tool struct {
	session *mcp.ClientSession
	conn    *Connection // 非空时调用经由它发送，session 只是创建时的会话
	name    string      // MCP 原始名称
	spec    agentkit.ToolSpec
	kind    agentkit.ActionKind
	trusted bool
}

var _ agentkit.Tool = (*tool)(nil)

func newTool(session *mcp.ClientSession, t *mcp.Tool, opts Options) (*tool, error) {
	params, err := json.Marshal(t.InputSchema)
	if err != nil {
		return nil, fmt.Errorf("mcp: tool %q: marshal input schema: %w", t.Name, err)
	}
	if string(params) == "null" {
		params = json.RawMessage(`{"type":"object"}`)
	}
	desc := t.Description
	if desc == "" && t.Annotations != nil {
		desc = t.Annotations.Title
	}
	kind := inferKind(t)
	if opts.Kind != nil {
		kind = opts.Kind(t)
	}
	return &tool{
		session: session,
		name:    t.Name,
		spec:    agentkit.ToolSpec{Name: opts.Prefix + t.Name, Description: desc, Parameters: params},
		kind:    kind,
		trusted: opts.Trusted,
	}, nil
}

// inferKind 按 MCP 规范的注解默认值推断：未声明 readOnly 的工具默认可能有破坏性。
func inferKind(t *mcp.Tool) agentkit.ActionKind {
	a := t.Annotations
	switch {
	case a == nil:
		return agentkit.ActionDestructive
	case a.ReadOnlyHint:
		return agentkit.ActionRead
	case a.DestructiveHint != nil && !*a.DestructiveHint:
		return agentkit.ActionWrite
	default:
		return agentkit.ActionDestructive
	}
}

func (t *tool) Spec() agentkit.ToolSpec   { return t.spec }
func (t *tool) Kind() agentkit.ActionKind { return t.kind }
func (t *tool) MCPName() string           { return t.name }

// Session 返回创建该工具的会话。经 Connect 取得的工具重连后，它可能已经失效。
func (t *tool) Session() *mcp.ClientSession { return t.session }

// Call 实现 agentkit.Tool。MCP 返回 isError 时作为工具错误交给模型。
func (t *tool) Call(ctx context.Context, args json.RawMessage) (agentkit.ToolResponse, error) {
	var res *mcp.CallToolResult
	var err error
	if t.conn != nil {
		res, err = t.conn.call(ctx, t, args)
	} else {
		res, err = t.session.CallTool(ctx, &mcp.CallToolParams{Name: t.name, Arguments: args})
	}
	if err != nil {
		return agentkit.ToolResponse{}, fmt.Errorf("mcp call %s: %w", t.name, err)
	}
	content := render(res)
	if res.IsError {
		if content == "" {
			content = "tool reported an error"
		}
		return agentkit.ToolResponse{}, errors.New(content)
	}
	return agentkit.ToolResponse{Content: content, Untrusted: !t.trusted}, nil
}

// render 把 MCP 结果转为文本：文本内容原样拼接，结构化内容序列化为 JSON，
// 二进制内容只给出类型与大小（原始数据不进入模型上下文）。
func render(res *mcp.CallToolResult) string {
	var parts []string
	for _, c := range res.Content {
		switch x := c.(type) {
		case *mcp.TextContent:
			parts = append(parts, x.Text)
		case *mcp.ImageContent:
			parts = append(parts, fmt.Sprintf("[image %s, %d bytes]", x.MIMEType, len(x.Data)))
		case *mcp.AudioContent:
			parts = append(parts, fmt.Sprintf("[audio %s, %d bytes]", x.MIMEType, len(x.Data)))
		case *mcp.ResourceLink:
			parts = append(parts, fmt.Sprintf("[resource %s %s]", x.Name, x.URI))
		case *mcp.EmbeddedResource:
			if r := x.Resource; r != nil {
				if r.Text != "" {
					parts = append(parts, r.Text)
				} else {
					parts = append(parts, fmt.Sprintf("[resource %s, %d bytes]", r.URI, len(r.Blob)))
				}
			}
		}
	}
	if len(parts) == 0 && res.StructuredContent != nil {
		if b, err := json.Marshal(res.StructuredContent); err == nil {
			return string(b)
		}
	}
	return strings.Join(parts, "\n")
}
