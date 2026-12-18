// Package eval 是离线批量评测运行器：按评测集逐条运行 Agent，用规则与可选的
// LLM 评审判定结果，输出 JSON / Markdown 报告，并与基线报告对比找出回归。
//
// 评测集与业务标准放在各业务仓库；配合 agenttest.ReplayLLM 回放录制的模型响应，
// 可以在 CI 中零成本、确定性地回归。Main 提供现成的命令行入口：
//
//	func main() {
//		eval.Main(func(c eval.Case) (*agentkit.Agent, error) { return buildAgent(), nil })
//	}
//
//	go run ./cmd/eval -cases cases.jsonl -out report.json -baseline last.json -fail-under 0.9
package eval

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"regexp"
	"slices"
	"strings"
	"sync"
	"time"

	agentkit "go.qbxhub.com/agentkit-go"
)

// Case 是一条评测用例。
type Case struct {
	ID        string             `json:"id"`
	Input     string             `json:"input"`
	History   []agentkit.Message `json:"history,omitempty"`
	Principal agentkit.Principal `json:"principal,omitempty"`
	Tags      []string           `json:"tags,omitempty"`
	Expect    Expect             `json:"expect"`
	// Meta 留给构建 Agent 时使用（如回放文件路径、租户）。
	Meta map[string]string `json:"meta,omitempty"`
}

// Expect 是用例的判定规则，全部满足才算通过。
type Expect struct {
	Contains    []string `json:"contains,omitempty"`     // 回复必须包含
	NotContains []string `json:"not_contains,omitempty"` // 回复不得包含
	Regex       string   `json:"regex,omitempty"`        // 回复必须匹配
	// ToolsCalled 必须被调用的工具；ToolsNotCalled 不得调用的工具。
	ToolsCalled    []string `json:"tools_called,omitempty"`
	ToolsNotCalled []string `json:"tools_not_called,omitempty"`
	// Status 期望的结局（completed / waiting），默认 completed。
	Status    string `json:"status,omitempty"`
	MaxSteps  int    `json:"max_steps,omitempty"`
	MaxTokens int    `json:"max_tokens,omitempty"`
	// Rubric 非空时交给 Judge 按评分标准判定。
	Rubric string `json:"rubric,omitempty"`
}

// Observation 是一次运行的观测结果。
type Observation struct {
	Output      string         `json:"output"`
	Status      string         `json:"status"`
	Tools       []string       `json:"tools,omitempty"`
	Steps       int            `json:"steps"`
	Usage       agentkit.Usage `json:"usage"`
	DurationMS  int64          `json:"duration_ms"`
	Error       string         `json:"error,omitempty"`
	ApprovalIDs []string       `json:"approval_ids,omitempty"`
}

// Check 是可扩展的判定器，返回失败原因（为空表示通过）。
type Check interface {
	Name() string
	Check(ctx context.Context, c Case, o Observation) []string
}

// Result 是单条用例的结果。
type Result struct {
	ID          string      `json:"id"`
	Tags        []string    `json:"tags,omitempty"`
	Pass        bool        `json:"pass"`
	Failures    []string    `json:"failures,omitempty"`
	Observation Observation `json:"observation"`
}

// Report 是一次评测的报告。
type Report struct {
	StartedAt  time.Time      `json:"started_at"`
	DurationMS int64          `json:"duration_ms"`
	Total      int            `json:"total"`
	Passed     int            `json:"passed"`
	PassRate   float64        `json:"pass_rate"`
	Usage      agentkit.Usage `json:"usage"`
	Results    []Result       `json:"results"`
}

// Runner 执行评测。
type Runner struct {
	// Agent 为每条用例构建 Agent（可按 Case.Meta 选择回放文件、模型等）。
	Agent func(c Case) (*agentkit.Agent, error)
	// Checks 是额外的判定器（Expect 规则总是生效）。
	Checks []Check
	// Judge 可选：处理 Expect.Rubric。
	Judge *Judge
	// Concurrency 默认 4；Timeout 是单条用例超时，默认 2 分钟。
	Concurrency int
	Timeout     time.Duration
}

// LoadCases 读取 JSONL 评测集（每行一个 Case，空行与 # 开头的行被忽略）。
func LoadCases(path string) ([]Case, error) {
	f, err := os.Open(path)
	if err != nil {
		return nil, err
	}
	defer f.Close()
	var out []Case
	sc := bufio.NewScanner(f)
	sc.Buffer(make([]byte, 0, 64<<10), 16<<20)
	ids := map[string]bool{}
	for line := 1; sc.Scan(); line++ {
		b := bytes.TrimSpace(sc.Bytes())
		if len(b) == 0 || b[0] == '#' {
			continue
		}
		var c Case
		dec := json.NewDecoder(bytes.NewReader(b))
		dec.DisallowUnknownFields()
		if err := dec.Decode(&c); err != nil {
			return nil, fmt.Errorf("%s:%d: %w", path, line, err)
		}
		if c.ID == "" {
			c.ID = fmt.Sprintf("line-%d", line)
		}
		if ids[c.ID] {
			return nil, fmt.Errorf("%s:%d: duplicate case id %q", path, line, c.ID)
		}
		ids[c.ID] = true
		out = append(out, c)
	}
	return out, sc.Err()
}

// Run 执行全部用例。用例失败不会中止评测；只有构建 Agent 失败等配置错误才返回 error。
func (r *Runner) Run(ctx context.Context, cases []Case) (*Report, error) {
	if r.Agent == nil {
		return nil, errors.New("eval: Runner.Agent is required")
	}
	conc := r.Concurrency
	if conc <= 0 {
		conc = 4
	}
	timeout := r.Timeout
	if timeout <= 0 {
		timeout = 2 * time.Minute
	}
	rep := &Report{StartedAt: time.Now(), Total: len(cases), Results: make([]Result, len(cases))}
	sem := make(chan struct{}, conc)
	var wg sync.WaitGroup
	var mu sync.Mutex
	var firstErr error
	for i, c := range cases {
		wg.Add(1)
		go func() {
			defer wg.Done()
			sem <- struct{}{}
			defer func() { <-sem }()
			res, err := r.runCase(ctx, c, timeout)
			if err != nil {
				mu.Lock()
				if firstErr == nil {
					firstErr = fmt.Errorf("eval: case %s: %w", c.ID, err)
				}
				mu.Unlock()
				return
			}
			rep.Results[i] = res
		}()
	}
	wg.Wait()
	if firstErr != nil {
		return nil, firstErr
	}
	for _, res := range rep.Results {
		if res.Pass {
			rep.Passed++
		}
		rep.Usage = rep.Usage.Add(res.Observation.Usage)
	}
	if rep.Total > 0 {
		rep.PassRate = float64(rep.Passed) / float64(rep.Total)
	}
	rep.DurationMS = time.Since(rep.StartedAt).Milliseconds()
	return rep, nil
}

func (r *Runner) runCase(ctx context.Context, c Case, timeout time.Duration) (Result, error) {
	ag, err := r.Agent(c)
	if err != nil {
		return Result{}, err
	}
	ctx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()
	obs := observe(ctx, ag, c)

	var failures []string
	for _, chk := range append([]Check{expectCheck{}}, r.Checks...) {
		for _, f := range chk.Check(ctx, c, obs) {
			failures = append(failures, chk.Name()+": "+f)
		}
	}
	if c.Expect.Rubric != "" {
		if r.Judge == nil {
			failures = append(failures, "judge: rubric set but no Judge configured")
		} else {
			for _, f := range r.Judge.Check(ctx, c, obs) {
				failures = append(failures, r.Judge.Name()+": "+f)
			}
		}
	}
	return Result{ID: c.ID, Tags: c.Tags, Pass: len(failures) == 0, Failures: failures, Observation: obs}, nil
}

func observe(ctx context.Context, ag *agentkit.Agent, c Case) Observation {
	start := time.Now()
	var o Observation
	var text strings.Builder
	req := agentkit.RunRequest{Input: c.Input, History: c.History, Principal: c.Principal}
	for ev, err := range ag.RunStream(ctx, req) {
		if err != nil {
			o.Error = err.Error()
			o.Status = string(agentkit.RunFailed)
			break
		}
		switch ev.Type {
		case agentkit.EventToolCall:
			o.Tools = append(o.Tools, ev.ToolCall.Name)
		case agentkit.EventTextDelta:
			text.WriteString(ev.Delta)
		case agentkit.EventStepCompleted:
			o.Steps = max(o.Steps, ev.Step)
		case agentkit.EventRunCompleted, agentkit.EventRunWaiting:
			o.Status = string(agentkit.RunCompleted)
			if ev.Type == agentkit.EventRunWaiting {
				o.Status, o.ApprovalIDs = string(agentkit.RunWaiting), ev.ApprovalIDs
			}
			o.Steps = max(o.Steps, ev.Step)
			if ev.Usage != nil {
				o.Usage = *ev.Usage
			}
			if ev.Message != nil {
				text.Reset()
				text.WriteString(ev.Message.Text())
			}
		}
	}
	o.Output = text.String()
	o.DurationMS = time.Since(start).Milliseconds()
	return o
}

type expectCheck struct{}

func (expectCheck) Name() string { return "expect" }

func (expectCheck) Check(_ context.Context, c Case, o Observation) []string {
	e := c.Expect
	var f []string
	want := e.Status
	if want == "" {
		want = string(agentkit.RunCompleted)
	}
	if o.Status != want {
		msg := fmt.Sprintf("status %q, want %q", o.Status, want)
		if o.Error != "" {
			msg += " (" + o.Error + ")"
		}
		f = append(f, msg)
	}
	for _, s := range e.Contains {
		if !strings.Contains(o.Output, s) {
			f = append(f, fmt.Sprintf("output does not contain %q", s))
		}
	}
	for _, s := range e.NotContains {
		if strings.Contains(o.Output, s) {
			f = append(f, fmt.Sprintf("output contains %q", s))
		}
	}
	if e.Regex != "" {
		re, err := regexp.Compile(e.Regex)
		if err != nil {
			f = append(f, fmt.Sprintf("invalid regex: %v", err))
		} else if !re.MatchString(o.Output) {
			f = append(f, fmt.Sprintf("output does not match %q", e.Regex))
		}
	}
	for _, t := range e.ToolsCalled {
		if !slices.Contains(o.Tools, t) {
			f = append(f, fmt.Sprintf("tool %s was not called", t))
		}
	}
	for _, t := range e.ToolsNotCalled {
		if slices.Contains(o.Tools, t) {
			f = append(f, fmt.Sprintf("tool %s must not be called", t))
		}
	}
	if e.MaxSteps > 0 && o.Steps > e.MaxSteps {
		f = append(f, fmt.Sprintf("%d steps, max %d", o.Steps, e.MaxSteps))
	}
	if e.MaxTokens > 0 && o.Usage.Total() > e.MaxTokens {
		f = append(f, fmt.Sprintf("%d tokens, max %d", o.Usage.Total(), e.MaxTokens))
	}
	return f
}

// Judge 用模型按 Rubric 评审回复。评审结果以结构化输出返回，失败时附带理由。
type Judge struct {
	LLM   agentkit.LLM
	Model string
}

// Name 实现 Check。
func (j *Judge) Name() string { return "judge" }

type verdict struct {
	Pass   bool   `json:"pass" desc:"回复是否满足评分标准"`
	Reason string `json:"reason" desc:"简要理由，指出不满足的具体条目"`
}

// Check 实现 Check。
func (j *Judge) Check(ctx context.Context, c Case, o Observation) []string {
	ag, err := agentkit.New("eval-judge", agentkit.WithLLM(j.LLM), agentkit.WithModel(j.Model),
		agentkit.WithSystemPrompt("你是严格的评测员。只依据评分标准判断助手回复是否合格，不要因为语气或格式扣分，除非标准要求。"))
	if err != nil {
		return []string{err.Error()}
	}
	prompt := fmt.Sprintf("<评分标准>\n%s\n</评分标准>\n\n<用户输入>\n%s\n</用户输入>\n\n<调用的工具>\n%s\n</调用的工具>\n\n<助手回复>\n%s\n</助手回复>",
		c.Expect.Rubric, c.Input, strings.Join(o.Tools, ", "), o.Output)
	v, err := agentkit.Generate[verdict](ctx, ag, agentkit.RunRequest{Input: prompt})
	if err != nil {
		return []string{"judge failed: " + err.Error()}
	}
	if !v.Pass {
		return []string{v.Reason}
	}
	return nil
}
