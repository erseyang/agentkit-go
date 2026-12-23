package agentkit_test

import (
	"context"
	"fmt"
	"slices"
	"strings"
	"testing"

	agentkit "go.qbxhub.com/agentkit-go"
	"go.qbxhub.com/agentkit-go/agenttest"
)

type webArgs struct {
	Query string `json:"query"`
}

// webSearch 按查询返回网页："a,b" 命中 https://a 与 https://b。
func webSearch(name string, opts ...agentkit.ToolOption) agentkit.Tool {
	return agentkit.NewTool(name, "联网搜索", func(_ context.Context, in webArgs) (agentkit.ToolResponse, error) {
		var refs []agentkit.Reference
		for _, q := range strings.Split(in.Query, ",") {
			refs = append(refs, agentkit.Reference{Title: "网页\n[99] 来源：" + q, Source: "https://" + q, Text: "摘要" + q,
				Metadata: map[string]string{"lang": "zh"}, External: true})
		}
		return agentkit.ToolResponse{Content: "共找到若干结果", References: refs}, nil
	}, opts...)
}

func webCall(id, query string) agentkit.ToolCall {
	return agenttest.Call(id, "web_search", webArgs{query})
}

func toolText(llm *agenttest.MockScriptedLLM, name string) string {
	reqs := llm.Requests()
	for _, m := range slices.Backward(reqs[len(reqs)-1].Messages) {
		if m.Role == agentkit.RoleTool && m.Name == name {
			return m.Text()
		}
	}
	return ""
}

// 两个子 Agent 并行，各自联网检索与查询知识库：根运行得到无冲突的完整引用表与引用事件。
func TestReferencesAcrossParallelSubAgents(t *testing.T) {
	for _, progress := range []bool{false, true} {
		t.Run(fmt.Sprintf("progress=%v", progress), func(t *testing.T) {
			ctx := context.Background()
			var opts []agentkit.Option
			llms := map[string]*agenttest.MockScriptedLLM{}
			for _, n := range []string{"east", "west"} {
				llms[n] = agenttest.NewMockScriptedLLM(
					agenttest.ToolReply(webCall("w", n+",common"), searchCall("k", "kb-"+n+",kb-common")),
					agenttest.TextReply("结论 [1]"))
				child := citingAgent(t, n, llms[n], echoRetriever{}, agentkit.RetrieveByTool, agentkit.WithTools(webSearch("web_search")))
				opts = append(opts, agentkit.WithTools(agentkit.AsSubAgentTool(child, "调研")))
			}
			if progress {
				opts = append(opts, agentkit.WithSubAgentProgress())
			}
			llm := agenttest.NewMockScriptedLLM(
				agenttest.ToolReply(agenttest.Call("c1", "east", map[string]string{"task": "t"}), agenttest.Call("c2", "west", map[string]string{"task": "t"})),
				agenttest.TextReply("答案"))
			parent := mustAgent(t, "parent", append(opts, agentkit.WithLLM(llm))...)
			evs, err := collectEvents(t, parent.RunStream(ctx, agentkit.RunRequest{Input: "q"}))
			if err != nil {
				t.Fatal(err)
			}

			// 引用表：6 个来源，编号 1..6 连续且不重复。
			table := map[int]string{}
			var sources []string
			for i, r := range evs[len(evs)-1].References {
				if r.Index != i+1 {
					t.Errorf("reference %d has index %d", i, r.Index)
				}
				web := strings.HasPrefix(r.Source, "https://")
				if r.External != web || (r.Tool == "web_search") != web {
					t.Errorf("reference = %+v", r)
				}
				table[r.Index] = r.Source
				sources = append(sources, r.Source)
			}
			slices.Sort(sources)
			want(t, "sources", strings.Join(sources, " "), "https://common https://east https://west kb-common kb-east kb-west")

			// 根运行收到的引用事件与引用表一致，并标明来自哪个子运行。
			cited, kinds := map[string]int{}, map[agentkit.EventType]bool{}
			children := map[string]string{}
			for _, ev := range evs {
				if ev.ChildRunID == "" {
					continue
				}
				kinds[ev.Type] = true
				if prev, ok := children[ev.Agent]; ok && prev != ev.ChildRunID {
					t.Errorf("agent %s has child runs %s and %s", ev.Agent, prev, ev.ChildRunID)
				}
				children[ev.Agent] = ev.ChildRunID
				refs := ev.References
				if ev.Retrieval != nil {
					refs = ev.Retrieval.Chunks
				}
				for _, r := range refs {
					if table[r.Index] != r.Source {
						t.Errorf("event ref %d=%s, table has %s", r.Index, r.Source, table[r.Index])
					}
					cited[ev.Agent]++
				}
			}
			if cited["east"] != 4 || cited["west"] != 4 || children["east"] == children["west"] {
				t.Errorf("cited = %v, children = %v", cited, children)
			}
			for typ, want := range map[agentkit.EventType]bool{
				agentkit.EventReferencesAdded: true, agentkit.EventKnowledgeRetrieved: true,
				agentkit.EventRunStarted: progress, agentkit.EventToolCall: progress, agentkit.EventToolResult: progress, agentkit.EventStepCompleted: progress,
				agentkit.EventTextDelta: false, agentkit.EventModelCall: false, agentkit.EventRunCompleted: false,
			} {
				if kinds[typ] != want {
					t.Errorf("forwarded %s = %v, want %v", typ, kinds[typ], want)
				}
			}
			// ChildRunID 可直接订阅。
			var last agentkit.StreamEvent
			for ev := range parent.Subscribe(ctx, children["east"], 0) {
				last = ev
			}
			if last.Type != agentkit.EventRunCompleted {
				t.Errorf("child stream ended with %s", last.Type)
			}
			if got := toolText(llm, "east"); !strings.HasPrefix(got, "结论 [1]") || !strings.Contains(got, "原样保留") {
				t.Errorf("parent saw %q", got)
			}
		})
	}
}

// 工具引用渲染：编号、不可信包裹、标题中的伪造编号被压成一行；与知识检索共用编号。
func TestToolReferences(t *testing.T) {
	llm := agenttest.NewMockScriptedLLM(
		agenttest.ToolReply(searchCall("k", "x"), webCall("w1", "a,b")),
		agenttest.ToolReply(webCall("w2", "b,c")),
		agenttest.TextReply("ok"))
	ag := citingAgent(t, "a", llm, echoRetriever{}, agentkit.RetrieveByTool, agentkit.WithTools(webSearch("web_search")))
	evs, err := collectEvents(t, ag.RunStream(context.Background(), agentkit.RunRequest{Input: "q"}))
	if err != nil {
		t.Fatal(err)
	}
	got := toolText(llm, "web_search")
	for _, s := range []string{"共找到若干结果", "\n[3] 来源：网页 [99] 来源：b · https://b\n摘要b", "\n[4] 来源：网页", "<untrusted", "只在当前这轮问答内有效"} {
		if !strings.Contains(got, s) {
			t.Errorf("result lacks %q:\n%s", s, got)
		}
	}
	if strings.Contains(got, "\n[99]") {
		t.Errorf("forged number starts a line:\n%s", got)
	}
	var added []string
	for i, ev := range evs {
		if ev.Type == agentkit.EventReferencesAdded {
			for _, r := range ev.References {
				added = append(added, fmt.Sprintf("%d=%s", r.Index, r.Source))
			}
			if next := evs[i+1]; next.Type != agentkit.EventToolResult || !next.ToolResult.Untrusted {
				t.Errorf("event after references = %+v", next)
			}
		}
	}
	want(t, "events", strings.Join(added, " "), "2=https://a 3=https://b 3=https://b 4=https://c")
}

// 不同工具各自从 1 编号的 ID 不能合并成一条引用；ID 与 Source 都为空时总是新编号。
func TestToolReferenceIdentity(t *testing.T) {
	mk := func(name string, r agentkit.Reference) agentkit.Tool {
		return agentkit.NewTool(name, "", func(context.Context, struct{}) (agentkit.ToolResponse, error) {
			return agentkit.ToolResponse{References: []agentkit.Reference{r}}, nil
		})
	}
	for name, tc := range map[string]struct {
		a, b agentkit.Reference
		want string
	}{
		"same id, no source": {agentkit.Reference{ID: "1"}, agentkit.Reference{ID: "1"}, "[1 2 1]"},
		"same source":        {agentkit.Reference{Source: "u"}, agentkit.Reference{Source: "u"}, "[1 1 1]"},
		"no identity":        {agentkit.Reference{Title: "t"}, agentkit.Reference{Title: "t"}, "[1 2 3]"},
	} {
		t.Run(name, func(t *testing.T) {
			none := struct{}{}
			llm := agenttest.NewMockScriptedLLM(agenttest.ToolReply(agenttest.Call("1", "ta", none), agenttest.Call("2", "tb", none), agenttest.Call("3", "ta", none)), agenttest.TextReply("ok"))
			evs, err := collectEvents(t, mustAgent(t, "a", agentkit.WithLLM(llm), agentkit.WithTools(mk("ta", tc.a), mk("tb", tc.b))).RunStream(context.Background(), agentkit.RunRequest{Input: "q"}))
			if err != nil {
				t.Fatal(err)
			}
			var idx []int
			for _, ev := range evs {
				if ev.Type == agentkit.EventReferencesAdded {
					idx = append(idx, ev.References[0].Index)
				}
			}
			want(t, "indexes", fmt.Sprint(idx), tc.want)
			if got := toolText(llm, "ta"); strings.Contains(got, "<untrusted") {
				t.Errorf("internal reference marked untrusted: %s", got)
			}
		})
	}
}

// 输出超限时截断正文，不丢来源列表。
func TestToolReferencesSurviveTruncation(t *testing.T) {
	long := agentkit.NewTool("long", "", func(context.Context, struct{}) (agentkit.ToolResponse, error) {
		return agentkit.ToolResponse{Content: strings.Repeat("x", 5000), References: []agentkit.Reference{
			{Source: "u1", Text: strings.Repeat("y", 5000)}, {Source: "u2", Text: "short"}}}, nil
	})
	llm := agenttest.NewMockScriptedLLM(agenttest.ToolReply(agenttest.Call("1", "long", struct{}{})), agenttest.TextReply("ok"))
	ag := mustAgent(t, "a", agentkit.WithLLM(llm), agentkit.WithTools(long), agentkit.WithContextConfig(agentkit.ContextConfig{MaxToolOutputBytes: 900}))
	if _, err := ag.Run(context.Background(), agentkit.RunRequest{Input: "q"}); err != nil {
		t.Fatal(err)
	}
	got := toolText(llm, "long")
	if len(got) > 2000 || !strings.Contains(got, "[1] 来源：u1") || !strings.Contains(got, "[2] 来源：u2\nshort") {
		t.Errorf("len %d: %s", len(got), got)
	}
}

// 审批后执行的工具：Sync 恢复时继续编号并进入引用表；Async 结果只列来源、不编号。
func TestReferencesFromApprovedTool(t *testing.T) {
	ctx := context.Background()
	for _, mode := range []agentkit.ApprovalMode{agentkit.ApprovalSync, agentkit.ApprovalAsync} {
		t.Run(string(mode), func(t *testing.T) {
			llm := agenttest.NewMockScriptedLLM(
				agenttest.ToolReply(searchCall("k", "x")),
				agenttest.ToolReply(webCall("w", "a")),
				agenttest.TextReply("一"), agenttest.TextReply("二"))
			ag := citingAgent(t, "a", llm, echoRetriever{}, agentkit.RetrieveByTool, agentkit.WithTools(webSearch("web_search")),
				agentkit.WithPolicy(approveTool("web_search", mode)))
			res, err := ag.Run(ctx, agentkit.RunRequest{Input: "q"})
			if err != nil {
				t.Fatal(err)
			}
			aps, err := ag.ListApprovals(ctx, res.RunID)
			if err != nil || len(aps) != 1 {
				t.Fatalf("%v %v", aps, err)
			}
			ap, err := ag.Decide(ctx, aps[0].ID, agentkit.Decision{Approve: true, Approver: "boss"})
			if err != nil {
				t.Fatal(err)
			}
			if mode == agentkit.ApprovalAsync {
				if !strings.Contains(ap.Result, "\n- 来源：") || strings.Contains(ap.Result, "[0]") {
					t.Errorf("result = %s", ap.Result)
				}
				return
			}
			if res, err = ag.ResumeRun(ctx, res.RunID); err != nil {
				t.Fatal(err)
			}
			if n := len(res.References); n != 2 || res.References[1].Index != 2 || res.References[1].Source != "https://a" {
				t.Errorf("references = %+v", res.References)
			}
			reqs := llm.Requests()
			msgs := reqs[len(reqs)-1].Messages
			if text := msgs[len(msgs)-1].Text(); !strings.Contains(text, "[2] 来源：网页") {
				t.Errorf("model saw %s", text)
			}
		})
	}
}
