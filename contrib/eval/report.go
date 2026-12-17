package eval

import (
	"context"
	"encoding/json"
	"flag"
	"fmt"
	"io"
	"os"
	"slices"
	"strings"

	agentkit "go.qbxhub.com/agentkit-go"
)

// LoadReport 读取 JSON 报告（通常作为基线）。
func LoadReport(path string) (*Report, error) {
	b, err := os.ReadFile(path)
	if err != nil {
		return nil, err
	}
	var r Report
	if err := json.Unmarshal(b, &r); err != nil {
		return nil, fmt.Errorf("eval: parse report %s: %w", path, err)
	}
	return &r, nil
}

// WriteJSON 写出 JSON 报告。
func (r *Report) WriteJSON(w io.Writer) error {
	enc := json.NewEncoder(w)
	enc.SetIndent("", "  ")
	return enc.Encode(r)
}

// Diff 是与基线的对比。
type Diff struct {
	Regressions []string // 基线通过、本次失败
	Fixed       []string // 基线失败、本次通过
	New         []string // 基线中没有的用例
}

// Compare 对比基线与本次报告。
func Compare(baseline, current *Report) Diff {
	var d Diff
	base := map[string]bool{}
	if baseline != nil {
		for _, r := range baseline.Results {
			base[r.ID] = r.Pass
		}
	}
	for _, r := range current.Results {
		prev, ok := base[r.ID]
		switch {
		case !ok:
			d.New = append(d.New, r.ID)
		case prev && !r.Pass:
			d.Regressions = append(d.Regressions, r.ID)
		case !prev && r.Pass:
			d.Fixed = append(d.Fixed, r.ID)
		}
	}
	return d
}

// WriteMarkdown 写出便于贴进 PR 的 Markdown 摘要；baseline 可为空。
func (r *Report) WriteMarkdown(w io.Writer, baseline *Report) error {
	var b strings.Builder
	fmt.Fprintf(&b, "## 评测结果\n\n通过 **%d / %d**（%.1f%%），耗时 %.1fs，tokens %d\n\n",
		r.Passed, r.Total, r.PassRate*100, float64(r.DurationMS)/1000, r.Usage.Total())
	if baseline != nil {
		d := Compare(baseline, r)
		fmt.Fprintf(&b, "对比基线（%.1f%%）：回归 %d，修复 %d，新增 %d\n\n", baseline.PassRate*100, len(d.Regressions), len(d.Fixed), len(d.New))
		if len(d.Regressions) > 0 {
			fmt.Fprintf(&b, "**回归用例**：%s\n\n", strings.Join(d.Regressions, ", "))
		}
	}
	tags := map[string][2]int{}
	for _, res := range r.Results {
		for _, t := range res.Tags {
			v := tags[t]
			v[1]++
			if res.Pass {
				v[0]++
			}
			tags[t] = v
		}
	}
	if len(tags) > 0 {
		b.WriteString("| 标签 | 通过 | 总数 |\n| :--- | ---: | ---: |\n")
		keys := make([]string, 0, len(tags))
		for k := range tags {
			keys = append(keys, k)
		}
		slices.Sort(keys)
		for _, k := range keys {
			fmt.Fprintf(&b, "| %s | %d | %d |\n", k, tags[k][0], tags[k][1])
		}
		b.WriteString("\n")
	}
	var failed []Result
	for _, res := range r.Results {
		if !res.Pass {
			failed = append(failed, res)
		}
	}
	if len(failed) > 0 {
		b.WriteString("### 失败用例\n\n")
		for _, res := range failed {
			fmt.Fprintf(&b, "- **%s**：%s\n", res.ID, strings.Join(res.Failures, "；"))
		}
	}
	_, err := io.WriteString(w, b.String())
	return err
}

// Main 是评测命令行入口，供业务仓库包装成自己的 cmd：
//
//	-cases       评测集 JSONL（必填）
//	-out         JSON 报告输出路径
//	-md          Markdown 摘要输出路径（默认打印到标准输出）
//	-baseline    基线 JSON 报告，出现回归时退出码为 1
//	-fail-under  通过率低于该值时退出码为 1（0~1）
//	-tag         只运行带该标签的用例
//	-concurrency 并发数
func Main(build func(c Case) (*agentkit.Agent, error), checks ...Check) {
	os.Exit(run(os.Args[1:], build, checks, os.Stdout, os.Stderr))
}

func run(args []string, build func(c Case) (*agentkit.Agent, error), checks []Check, stdout, stderr io.Writer) int {
	fs := flag.NewFlagSet("eval", flag.ContinueOnError)
	fs.SetOutput(stderr)
	casesPath := fs.String("cases", "", "评测集 JSONL")
	out := fs.String("out", "", "JSON 报告输出路径")
	md := fs.String("md", "", "Markdown 摘要输出路径")
	basePath := fs.String("baseline", "", "基线 JSON 报告")
	failUnder := fs.Float64("fail-under", 0, "通过率阈值（0~1）")
	tag := fs.String("tag", "", "只运行带该标签的用例")
	conc := fs.Int("concurrency", 4, "并发数")
	if err := fs.Parse(args); err != nil {
		return 2
	}
	if *casesPath == "" {
		fmt.Fprintln(stderr, "eval: -cases is required")
		return 2
	}
	cases, err := LoadCases(*casesPath)
	if err != nil {
		fmt.Fprintln(stderr, err)
		return 2
	}
	if *tag != "" {
		cases = slices.DeleteFunc(cases, func(c Case) bool { return !slices.Contains(c.Tags, *tag) })
	}
	var baseline *Report
	if *basePath != "" {
		if baseline, err = LoadReport(*basePath); err != nil {
			fmt.Fprintln(stderr, err)
			return 2
		}
	}
	r := &Runner{Agent: build, Checks: checks, Concurrency: *conc}
	rep, err := r.Run(context.Background(), cases)
	if err != nil {
		fmt.Fprintln(stderr, err)
		return 2
	}
	if *out != "" {
		f, err := os.Create(*out)
		if err != nil {
			fmt.Fprintln(stderr, err)
			return 2
		}
		err = rep.WriteJSON(f)
		if cerr := f.Close(); err == nil {
			err = cerr
		}
		if err != nil {
			fmt.Fprintln(stderr, err)
			return 2
		}
	}
	mdOut := stdout
	if *md != "" {
		f, err := os.Create(*md)
		if err != nil {
			fmt.Fprintln(stderr, err)
			return 2
		}
		defer f.Close()
		mdOut = f
	}
	if err := rep.WriteMarkdown(mdOut, baseline); err != nil {
		fmt.Fprintln(stderr, err)
		return 2
	}
	code := 0
	if baseline != nil && len(Compare(baseline, rep).Regressions) > 0 {
		fmt.Fprintln(stderr, "eval: regressions against baseline")
		code = 1
	}
	if *failUnder > 0 && rep.PassRate < *failUnder {
		fmt.Fprintf(stderr, "eval: pass rate %.3f below %.3f\n", rep.PassRate, *failUnder)
		code = 1
	}
	return code
}
