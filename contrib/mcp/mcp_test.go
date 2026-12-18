package mcp_test

import (
	"context"
	"strings"
	"testing"

	"github.com/modelcontextprotocol/go-sdk/mcp"

	agentkit "go.qbxhub.com/agentkit-go"
	"go.qbxhub.com/agentkit-go/agenttest"
	agentmcp "go.qbxhub.com/agentkit-go/contrib/mcp"
)

type weatherIn struct {
	City string `json:"city" jsonschema:"城市名"`
}

type weatherOut struct {
	City string `json:"city"`
	Temp int    `json:"temp"`
}

func connect(t *testing.T) *mcp.ClientSession {
	t.Helper()
	ctx := context.Background()
	server := mcp.NewServer(&mcp.Implementation{Name: "weather", Version: "1.0.0"}, nil)
	mcp.AddTool(server, &mcp.Tool{Name: "get_weather", Description: "查询天气",
		Annotations: &mcp.ToolAnnotations{ReadOnlyHint: true}},
		func(_ context.Context, _ *mcp.CallToolRequest, in weatherIn) (*mcp.CallToolResult, weatherOut, error) {
			return nil, weatherOut{City: in.City, Temp: 12}, nil
		})
	mcp.AddTool(server, &mcp.Tool{Name: "fail", Description: "总是失败"},
		func(context.Context, *mcp.CallToolRequest, struct{}) (*mcp.CallToolResult, any, error) {
			return &mcp.CallToolResult{IsError: true, Content: []mcp.Content{&mcp.TextContent{Text: "upstream down"}}}, nil, nil
		})
	no := false
	server.AddTool(&mcp.Tool{Name: "note", Description: "写便签", InputSchema: map[string]any{"type": "object"},
		Annotations: &mcp.ToolAnnotations{DestructiveHint: &no}},
		func(context.Context, *mcp.CallToolRequest) (*mcp.CallToolResult, error) {
			return &mcp.CallToolResult{Content: []mcp.Content{
				&mcp.TextContent{Text: "已记录"},
				&mcp.ImageContent{MIMEType: "image/png", Data: []byte{1, 2, 3}},
			}}, nil
		})

	st, ct := mcp.NewInMemoryTransports()
	ss, err := server.Connect(ctx, st, nil)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { ss.Close() })
	cs, err := mcp.NewClient(&mcp.Implementation{Name: "agentkit-test"}, nil).Connect(ctx, ct, nil)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { cs.Close() })
	return cs
}

func TestToolsBridge(t *testing.T) {
	ctx := context.Background()
	cs := connect(t)
	tools, err := agentmcp.Tools(ctx, cs, agentmcp.Options{Prefix: "w_"})
	if err != nil {
		t.Fatal(err)
	}
	byName := map[string]agentkit.Tool{}
	for _, tl := range tools {
		byName[tl.Spec().Name] = tl
	}
	if len(byName) != 3 {
		t.Fatalf("tools = %v", byName)
	}
	if k := byName["w_get_weather"].Kind(); k != agentkit.ActionRead {
		t.Fatalf("readOnly → read, got %v", k)
	}
	if k := byName["w_note"].Kind(); k != agentkit.ActionWrite {
		t.Fatalf("destructive=false → write, got %v", k)
	}
	if k := byName["w_fail"].Kind(); k != agentkit.ActionDestructive {
		t.Fatalf("no annotations → destructive, got %v", k)
	}
	if !strings.Contains(string(byName["w_get_weather"].Spec().Parameters), `"city"`) {
		t.Fatalf("schema = %s", byName["w_get_weather"].Spec().Parameters)
	}

	resp, err := byName["w_note"].Call(ctx, []byte(`{}`))
	if err != nil || resp.Content != "已记录\n[image image/png, 3 bytes]" || !resp.Untrusted {
		t.Fatalf("%v %+v", err, resp)
	}
	if _, err := byName["w_fail"].Call(ctx, []byte(`{}`)); err == nil || !strings.Contains(err.Error(), "upstream down") {
		t.Fatalf("isError must surface as tool error: %v", err)
	}

	filtered, _ := agentmcp.Tools(ctx, cs, agentmcp.Options{Include: func(n string) bool { return n == "get_weather" }, Trusted: true})
	if len(filtered) != 1 {
		t.Fatalf("filtered = %d", len(filtered))
	}
}

func TestMCPToolInAgent(t *testing.T) {
	ctx := context.Background()
	tools, err := agentmcp.Tools(ctx, connect(t), agentmcp.Options{})
	if err != nil {
		t.Fatal(err)
	}
	llm := agenttest.NewMockScriptedLLM(
		agenttest.ToolReply(agenttest.Call("c1", "get_weather", `{"city":"上海"}`),
			agenttest.Call("c2", "get_weather", `{"city":1}`)),
		agenttest.TextReply("上海 12 度"),
	)
	ag, err := agentkit.New("assistant", agentkit.WithLLM(llm), agentkit.WithTools(tools...))
	if err != nil {
		t.Fatal(err)
	}
	var results []string
	for ev, err := range ag.RunStream(ctx, agentkit.RunRequest{Input: "上海天气"}) {
		if err != nil {
			t.Fatal(err)
		}
		if ev.Type == agentkit.EventToolResult {
			results = append(results, ev.ToolResult.Content)
		}
	}
	// 结构化结果序列化为 JSON 并加不可信定界；非法参数在本地按 MCP 的 Schema 被拦下。
	if len(results) != 2 || !strings.Contains(results[0], `{"city":"上海","temp":12}`) || !strings.Contains(results[0], "<untrusted_data>") {
		t.Fatalf("results = %q", results)
	}
	if !strings.Contains(results[1], "invalid arguments") {
		t.Fatalf("schema validation must run locally: %q", results[1])
	}
}
