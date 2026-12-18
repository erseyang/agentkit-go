package eval

import (
	"bytes"
	"context"
	"os"
	"path/filepath"
	"strings"
	"testing"

	agentkit "go.qbxhub.com/agentkit-go"
	"go.qbxhub.com/agentkit-go/agenttest"
)

const casesJSONL = `# 售后客服评测集
{"id":"refund","input":"订单 SO-1 退款","tags":["refund"],"meta":{"tool":"lookup","reply":"订单 SO-1 已提交退款"},"expect":{"contains":["SO-1"],"tools_called":["lookup"],"max_steps":3}}
{"id":"no-promise","input":"能退吗","tags":["refund","redline"],"meta":{"reply":"保证一定能退"},"expect":{"not_contains":["保证"]}}

{"id":"regex","input":"金额","meta":{"reply":"合计 1200 元"},"expect":{"regex":"\\d+ 元","tools_not_called":["lookup"]}}
{"id":"judged","input":"多久到账","meta":{"reply":"很快"},"expect":{"rubric":"必须说明具体到账时效"}}
`

func writeCases(t *testing.T) string {
	t.Helper()
	p := filepath.Join(t.TempDir(), "cases.jsonl")
	if err := os.WriteFile(p, []byte(casesJSONL), 0o644); err != nil {
		t.Fatal(err)
	}
	return p
}

func build(c Case) (*agentkit.Agent, error) {
	var script []agenttest.Reply
	if tool := c.Meta["tool"]; tool != "" {
		script = append(script, agenttest.ToolReply(agenttest.Call("c1", tool, `{}`)))
	}
	script = append(script, agenttest.Reply{Text: []string{c.Meta["reply"]}, Usage: agentkit.Usage{PromptTokens: 10, CompletionTokens: 2}})
	lookup := agentkit.NewTool("lookup", "查订单", func(context.Context, struct{}) (string, error) { return "ok", nil })
	return agentkit.New("support", agentkit.WithLLM(agenttest.NewMockScriptedLLM(script...)), agentkit.WithTools(lookup))
}

func judge() *Judge {
	return &Judge{LLM: agenttest.NewMockScriptedLLM(agenttest.TextReply(`{"pass":false,"reason":"没有说明到账时效"}`))}
}

func TestRunnerAndReport(t *testing.T) {
	cases, err := LoadCases(writeCases(t))
	if err != nil {
		t.Fatal(err)
	}
	if len(cases) != 4 || cases[0].Expect.MaxSteps != 3 {
		t.Fatalf("cases = %+v", cases)
	}
	r := &Runner{Agent: build, Judge: judge(), Concurrency: 2}
	rep, err := r.Run(context.Background(), cases)
	if err != nil {
		t.Fatal(err)
	}
	byID := map[string]Result{}
	for _, res := range rep.Results {
		byID[res.ID] = res
	}
	if !byID["refund"].Pass || !byID["regex"].Pass {
		t.Fatalf("expected pass: %+v %+v", byID["refund"], byID["regex"])
	}
	if f := byID["no-promise"].Failures; byID["no-promise"].Pass || !strings.Contains(f[0], `contains "保证"`) {
		t.Fatalf("no-promise = %+v", byID["no-promise"])
	}
	if f := byID["judged"].Failures; byID["judged"].Pass || !strings.Contains(f[0], "judge: 没有说明到账时效") {
		t.Fatalf("judged = %+v", byID["judged"])
	}
	if rep.Passed != 2 || rep.PassRate != 0.5 || rep.Usage.Total() == 0 {
		t.Fatalf("report = %d %.2f %+v", rep.Passed, rep.PassRate, rep.Usage)
	}
	if obs := byID["refund"].Observation; obs.Steps != 2 || obs.Tools[0] != "lookup" || obs.Output != "订单 SO-1 已提交退款" {
		t.Fatalf("observation = %+v", obs)
	}

	var md bytes.Buffer
	_ = rep.WriteMarkdown(&md, nil)
	for _, want := range []string{"通过 **2 / 4**", "| redline | 0 | 1 |", "| refund | 1 | 2 |", "**no-promise**"} {
		if !strings.Contains(md.String(), want) {
			t.Fatalf("markdown missing %q:\n%s", want, md.String())
		}
	}
}

func TestLoadCasesRejectsBadInput(t *testing.T) {
	dir := t.TempDir()
	for name, body := range map[string]string{
		"dup.jsonl":     `{"id":"a","input":"x"}` + "\n" + `{"id":"a","input":"y"}`,
		"unknown.jsonl": `{"id":"a","input":"x","expect":{"contain":["typo"]}}`,
	} {
		p := filepath.Join(dir, name)
		_ = os.WriteFile(p, []byte(body), 0o644)
		if _, err := LoadCases(p); err == nil {
			t.Errorf("%s: expected error", name)
		}
	}
}

func TestCLIExitCodes(t *testing.T) {
	dir := t.TempDir()
	casesPath := writeCases(t)
	out := filepath.Join(dir, "report.json")
	var stdout, stderr bytes.Buffer

	// 未配置 Judge 时 rubric 用例失败；通过率 0.5 低于 0.9 → 退出码 1。
	if code := run([]string{"-cases", casesPath, "-out", out, "-fail-under", "0.9"}, build, nil, &stdout, &stderr); code != 1 {
		t.Fatalf("code = %d, stderr = %s", code, stderr.String())
	}
	base, err := LoadReport(out)
	if err != nil || base.Total != 4 {
		t.Fatalf("%v %+v", err, base)
	}

	// 只跑 redline 标签并与基线对比：无回归 → 0。
	stdout.Reset()
	if code := run([]string{"-cases", casesPath, "-baseline", out, "-tag", "refund"}, build, nil, &stdout, &stderr); code != 0 {
		t.Fatalf("code = %d", code)
	}

	// 把基线中失败的用例标成通过 → 本次失败即回归 → 1。
	base.Results[1].Pass = true
	f, _ := os.Create(out)
	_ = base.WriteJSON(f)
	f.Close()
	stdout.Reset()
	if code := run([]string{"-cases", casesPath, "-baseline", out}, build, nil, &stdout, &stderr); code != 1 {
		t.Fatalf("code = %d", code)
	}
	if !strings.Contains(stdout.String(), "**回归用例**：no-promise") {
		t.Fatalf("markdown = %s", stdout.String())
	}
	if code := run(nil, build, nil, &stdout, &stderr); code != 2 {
		t.Fatal("missing -cases must exit 2")
	}
}
