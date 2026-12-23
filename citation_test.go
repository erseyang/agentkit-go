package agentkit_test

import (
	"context"
	"fmt"
	"maps"
	"regexp"
	"strings"
	"testing"
	"time"

	agentkit "go.qbxhub.com/agentkit-go"
	"go.qbxhub.com/agentkit-go/agenttest"
	"go.qbxhub.com/agentkit-go/core/run"
)

// echoRetriever 按查询文本返回片段：查询 "a,b" 命中文档 a 与 b。
type echoRetriever struct {
	delay func(query string) time.Duration
	meta  func(doc string) map[string]string
	noID  bool
}

func (r echoRetriever) Retrieve(_ context.Context, q agentkit.KnowledgeQuery) ([]agentkit.Chunk, error) {
	if r.delay != nil {
		time.Sleep(r.delay(q.Text))
	}
	var out []agentkit.Chunk
	for _, doc := range strings.Split(q.Text, ",") {
		c := agentkit.Chunk{ID: doc + "#0", DocID: doc, Source: doc, Text: "正文", Metadata: map[string]string{"page": "3"}}
		if r.noID {
			c.ID = ""
		}
		if r.meta != nil {
			c.Metadata = r.meta(doc)
		}
		out = append(out, c)
	}
	return out, nil
}

func searchCall(id, query string) agentkit.ToolCall {
	return agenttest.Call(id, agentkit.KnowledgeToolName, map[string]string{"query": query})
}

func citingAgent(t *testing.T, name string, llm agentkit.LLM, r agentkit.Retriever, mode agentkit.RetrievalMode, opts ...agentkit.Option) *agentkit.Agent {
	t.Helper()
	return mustAgent(t, name, append([]agentkit.Option{agentkit.WithLLM(llm),
		agentkit.WithKnowledge(agentkit.KnowledgeConfig{Retriever: r, Mode: mode})}, opts...)...)
}

var renderedRef = regexp.MustCompile(`(?m)^\[(\d+)\] 来源：(\S+)（`)

// shown 返回模型在最后一次请求中看到的「编号=来源」，按出现顺序。
func shown(llm *agenttest.MockScriptedLLM) string {
	reqs := llm.Requests()
	var out []string
	for _, m := range reqs[len(reqs)-1].Messages {
		for _, g := range renderedRef.FindAllStringSubmatch(m.Text(), -1) {
			out = append(out, g[1]+"="+g[2])
		}
	}
	return strings.Join(out, " ")
}

func refString(refs []agentkit.RetrievedRef) string {
	var out []string
	for _, r := range refs {
		out = append(out, fmt.Sprintf("%d=%s", r.Index, r.DocID))
	}
	return strings.Join(out, " ")
}

func eventRefs(evs []agentkit.StreamEvent) string {
	var out []string
	for _, ev := range evs {
		if ev.Type == agentkit.EventKnowledgeRetrieved {
			out = append(out, refString(ev.Retrieval.Chunks))
		}
	}
	return strings.Join(out, " ")
}

func want(t *testing.T, what, got, want string) {
	t.Helper()
	if got != want {
		t.Errorf("%s = %q, want %q", what, got, want)
	}
}

// 自动检索、同一步并行、跨步骤检索的编号不冲突；重复片段沿用原编号。
func TestCitationsUniqueWithinRun(t *testing.T) {
	llm := agenttest.NewMockScriptedLLM(
		agenttest.ToolReply(searchCall("c1", "a,b"), searchCall("c2", "c,a")),
		agenttest.ToolReply(searchCall("c3", "auto,d")),
		agenttest.TextReply("答案 [2][5]"),
	)
	// 先发起的检索后完成，编号仍按调用顺序分配。
	r := echoRetriever{delay: func(q string) time.Duration {
		if q == "a,b" {
			return 30 * time.Millisecond
		}
		return 0
	}}
	ag := citingAgent(t, "a", llm, r, agentkit.RetrieveBoth)
	evs, err := collectEvents(t, ag.RunStream(context.Background(), agentkit.RunRequest{Input: "auto"}))
	if err != nil {
		t.Fatal(err)
	}
	const all = "1=auto 2=a 3=b 4=c 2=a 1=auto 5=d"
	want(t, "shown to model", shown(llm), all)
	want(t, "events", eventRefs(evs), all)
	last := evs[len(evs)-1]
	want(t, "run_completed", refString(last.References), "1=auto 2=a 3=b 4=c 5=d")
	if !maps.Equal(last.References[0].Metadata, map[string]string{"page": "3"}) {
		t.Errorf("metadata = %v", last.References[0].Metadata)
	}
}

// 恢复后继续累加；无引用表的旧检查点跳过已交给模型的编号。
func TestCitationsContinueAfterResume(t *testing.T) {
	for _, legacy := range []bool{false, true} {
		t.Run(fmt.Sprintf("legacy=%v", legacy), func(t *testing.T) {
			ctx := context.Background()
			runs := run.NewMemoryRepository()
			refund := (&refunds{}).tool(agentkit.BlockOnApproval())
			llm := agenttest.NewMockScriptedLLM(
				agenttest.ToolReply(searchCall("c1", "a,b")),
				agenttest.ToolReply(agenttest.Call("c2", refund.Spec().Name, refundArgs{"SO-1", 1})),
				agenttest.ToolReply(searchCall("c3", "b,c")),
				agenttest.TextReply("完成"),
			)
			ag := citingAgent(t, "a", llm, echoRetriever{}, agentkit.RetrieveBoth, agentkit.WithTools(refund),
				agentkit.WithStores(agentkit.Stores{Runs: runs}),
				agentkit.WithPolicy(approveTool(refund.Spec().Name, agentkit.ApprovalSync)))
			res, err := ag.Run(ctx, agentkit.RunRequest{Input: "auto"})
			if err != nil || res.Status != agentkit.RunWaiting {
				t.Fatalf("%v %+v", err, res)
			}
			want(t, "run_waiting", refString(res.References), "1=auto 2=a 3=b")
			if legacy {
				r, err := runs.Get(ctx, res.RunID)
				if err != nil {
					t.Fatal(err)
				}
				r.Checkpoint.References = nil
				if err := runs.Save(ctx, r, r.Version); err != nil {
					t.Fatal(err)
				}
			}
			if _, err := ag.Decide(ctx, res.ApprovalIDs[0], agentkit.Decision{Approve: true, Approver: "boss"}); err != nil {
				t.Fatal(err)
			}
			if res, err = ag.ResumeRun(ctx, res.RunID); err != nil || res.Status != agentkit.RunCompleted {
				t.Fatalf("%v %+v", err, res)
			}
			if legacy {
				// 旧检查点不知道 [3] 是哪个片段，只保证新编号不冲突。
				want(t, "shown to model", shown(llm), "1=auto 2=a 3=b 4=b 5=c")
				want(t, "run_completed", refString(res.References), "4=b 5=c")
				return
			}
			want(t, "shown to model", shown(llm), "1=auto 2=a 3=b 3=b 4=c")
			want(t, "run_completed", refString(res.References), "1=auto 2=a 3=b 4=c")
		})
	}
}

// 子 Agent 与父 Agent 共用编号，子 Agent 挂起恢复后同样成立。
func TestCitationsSharedWithSubAgent(t *testing.T) {
	ctx := context.Background()
	refund := (&refunds{}).tool(agentkit.BlockOnApproval())
	name := refund.Spec().Name
	childLLM := agenttest.NewMockScriptedLLM(
		agenttest.ToolReply(searchCall("k1", "x")),
		agenttest.ToolReply(agenttest.Call("k2", name, refundArgs{"SO-1", 1})),
		agenttest.ToolReply(searchCall("k3", "p,y")),
		agenttest.TextReply("子答案 [2][3]"),
	)
	child := citingAgent(t, "child", childLLM, echoRetriever{}, agentkit.RetrieveByTool, agentkit.WithTools(refund),
		agentkit.WithPolicy(approveTool(name, agentkit.ApprovalSync)))
	llm := agenttest.NewMockScriptedLLM(
		agenttest.ToolReply(searchCall("c1", "p")),
		agenttest.ToolReply(agenttest.Call("c2", "child", map[string]string{"task": "t"})),
		agenttest.TextReply("等待审批"),
		agenttest.ToolReply(searchCall("c3", "y,z")),
		agenttest.TextReply("答案 [2][4]"),
	)
	parent := citingAgent(t, "parent", llm, echoRetriever{}, agentkit.RetrieveByTool, agentkit.WithTools(agentkit.AsSubAgentTool(child, "子助手")))
	res, err := parent.Run(ctx, agentkit.RunRequest{Input: "q"})
	if err != nil || res.Status != agentkit.RunWaiting {
		t.Fatalf("%v %+v", err, res)
	}
	want(t, "run_waiting", refString(res.References), "1=p 2=x")
	if _, err := parent.Decide(ctx, res.ApprovalIDs[0], agentkit.Decision{Approve: true, Approver: "boss"}); err != nil {
		t.Fatal(err)
	}
	if res, err = parent.ResumeRun(ctx, res.RunID); err != nil || res.Status != agentkit.RunCompleted {
		t.Fatalf("%v %+v", err, res)
	}
	want(t, "child saw", shown(childLLM), "2=x 1=p 3=y")
	want(t, "parent saw", shown(llm), "1=p 3=y 4=z")
	want(t, "run_completed", refString(res.References), "1=p 2=x 3=y 4=z")
}

// 空 ID 无法判断重复；同 ID 但元数据（如文档版本）变化时是另一条引用。
func TestCitationIdentity(t *testing.T) {
	version := 0
	for name, tc := range map[string]struct {
		r    echoRetriever
		want string
	}{
		"empty id": {echoRetriever{noID: true}, "1=a 2=b 3=a"},
		"metadata changed": {echoRetriever{meta: func(string) map[string]string {
			version++
			return map[string]string{"version": fmt.Sprint(version)}
		}}, "1=a 2=b 3=a"},
		"no metadata": {echoRetriever{meta: func(string) map[string]string { return nil }}, "1=a 2=b 1=a"},
	} {
		t.Run(name, func(t *testing.T) {
			llm := agenttest.NewMockScriptedLLM(agenttest.ToolReply(searchCall("c1", "a,b")), agenttest.ToolReply(searchCall("c2", "a")), agenttest.TextReply("ok"))
			if _, err := citingAgent(t, "a", llm, tc.r, agentkit.RetrieveByTool).Run(context.Background(), agentkit.RunRequest{Input: "q"}); err != nil {
				t.Fatal(err)
			}
			want(t, "shown to model", shown(llm), tc.want)
		})
	}
}

// 新一轮重新编号，资料块（自动与工具）都注明编号只对本轮有效，且不受自定义工具描述影响。
func TestCitationsScopedToTurn(t *testing.T) {
	ctx := context.Background()
	llm := agenttest.NewMockScriptedLLM(
		agenttest.ToolReply(searchCall("c1", "a")), agenttest.TextReply("旧答案 [2]"),
		agenttest.ToolReply(searchCall("c2", "b")), agenttest.TextReply("新答案 [2]"))
	ag := mustAgent(t, "a", agentkit.WithLLM(llm), agentkit.WithKnowledge(agentkit.KnowledgeConfig{
		Retriever: echoRetriever{}, Mode: agentkit.RetrieveBoth, Description: "自定义描述"}))
	var res *agentkit.Result
	for _, in := range []string{"q1", "q2"} {
		var err error
		if res, err = ag.Run(ctx, agentkit.RunRequest{SessionID: "s", Input: in}); err != nil {
			t.Fatal(err)
		}
	}
	want(t, "shown to model", shown(llm), "1=q1 2=a 1=q2 2=b")
	want(t, "references", refString(res.References), "1=q2 2=b")
	reqs := llm.Requests()
	for _, m := range reqs[len(reqs)-1].Messages {
		if renderedRef.MatchString(m.Text()) && !strings.Contains(m.Text(), "只在当前这轮问答内有效") {
			t.Errorf("%s message lacks the scope notice: %s", m.Role, m.Text())
		}
	}
}
