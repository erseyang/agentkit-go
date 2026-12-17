package sandbox_test

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"

	agentkit "go.qbxhub.com/agentkit-go"
	"go.qbxhub.com/agentkit-go/agenttest"
	"go.qbxhub.com/agentkit-go/contrib/sandbox"
)

// fakeService 模拟沙箱服务：代码 "set k=v" 写变量，"get k" 打印变量。
type fakeService struct {
	mu        sync.Mutex
	next      int
	sessions  map[string]map[string]string
	snapshots map[string]map[string]string
	closed    []string
	token     string
}

func newFake(t *testing.T) (*fakeService, *httptest.Server) {
	f := &fakeService{sessions: map[string]map[string]string{}, snapshots: map[string]map[string]string{}}
	srv := httptest.NewServer(http.HandlerFunc(f.serve))
	t.Cleanup(srv.Close)
	return f, srv
}

func (f *fakeService) serve(w http.ResponseWriter, r *http.Request) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.token = r.Header.Get("Authorization")
	parts := strings.Split(strings.Trim(r.URL.Path, "/"), "/") // v1 sessions {id} {action}
	write := func(v any) { _ = json.NewEncoder(w).Encode(v) }
	switch {
	case r.Method == http.MethodPost && len(parts) == 2:
		var in struct {
			SnapshotID string `json:"snapshot_id"`
		}
		_ = json.NewDecoder(r.Body).Decode(&in)
		vars := map[string]string{}
		if in.SnapshotID != "" {
			snap, ok := f.snapshots[in.SnapshotID]
			if !ok {
				http.Error(w, "gone", http.StatusGone)
				return
			}
			for k, v := range snap {
				vars[k] = v
			}
		}
		f.next++
		id := fmt.Sprintf("s%d", f.next)
		f.sessions[id] = vars
		write(map[string]string{"session_id": id})
	case r.Method == http.MethodPost && len(parts) == 4 && parts[3] == "execute":
		vars, ok := f.sessions[parts[2]]
		if !ok {
			http.Error(w, "no session", http.StatusNotFound)
			return
		}
		var in sandbox.ExecRequest
		_ = json.NewDecoder(r.Body).Decode(&in)
		res := sandbox.ExecResult{}
		switch {
		case strings.HasPrefix(in.Code, "set "):
			k, v, _ := strings.Cut(strings.TrimPrefix(in.Code, "set "), "=")
			vars[k] = v
		case strings.HasPrefix(in.Code, "get "):
			v, ok := vars[strings.TrimPrefix(in.Code, "get ")]
			if !ok {
				res.Stderr, res.ExitCode = "NameError", 1
			}
			res.Stdout = v
		case in.Code == "spam":
			res.Stdout = strings.Repeat("x", 100) + "END"
		case in.Code == "oom":
			res.Error = "memory limit exceeded"
		}
		write(res)
	case r.Method == http.MethodPost && len(parts) == 4 && parts[3] == "snapshot":
		id := "snap-" + parts[2]
		f.snapshots[id] = f.sessions[parts[2]]
		write(map[string]string{"snapshot_id": id})
	case r.Method == http.MethodDelete && len(parts) == 3:
		delete(f.sessions, parts[2])
		f.closed = append(f.closed, parts[2])
	default:
		http.Error(w, "bad request", http.StatusBadRequest)
	}
}

type syncPolicy struct{}

func (syncPolicy) CanUse(context.Context, agentkit.Principal, agentkit.ToolSpec, agentkit.ActionKind) bool {
	return true
}

func (syncPolicy) Evaluate(_ context.Context, _ agentkit.Principal, call agentkit.ToolCall, _ agentkit.ActionKind) (agentkit.Verdict, error) {
	if call.Name == "refund" {
		return agentkit.Verdict{Kind: agentkit.VerdictRequireApproval, Mode: agentkit.ApprovalSync}, nil
	}
	return agentkit.Verdict{Kind: agentkit.VerdictAllow}, nil
}

func results(evs []agentkit.StreamEvent) map[string]string {
	out := map[string]string{}
	for _, ev := range evs {
		if ev.Type == agentkit.EventToolResult {
			out[ev.ToolResult.ToolCallID] = ev.ToolResult.Content
		}
	}
	return out
}

func collect(t *testing.T, seq func(func(agentkit.StreamEvent, error) bool)) []agentkit.StreamEvent {
	t.Helper()
	var evs []agentkit.StreamEvent
	for ev, err := range seq {
		if err != nil {
			t.Fatal(err)
		}
		evs = append(evs, ev)
	}
	return evs
}

func TestSessionSnapshotAcrossApproval(t *testing.T) {
	ctx := context.Background()
	fake, srv := newFake(t)
	var bgErrs []error
	sb, err := sandbox.New(sandbox.Config{Client: &sandbox.Client{BaseURL: srv.URL, Token: "secret"},
		OnError: func(err error) { bgErrs = append(bgErrs, err) }})
	if err != nil {
		t.Fatal(err)
	}
	refund := agentkit.NewTool("refund", "退款", func(context.Context, struct{}) (string, error) { return "ok", nil },
		agentkit.WithActionKind(agentkit.ActionWrite), agentkit.BlockOnApproval())
	llm := agenttest.NewMockScriptedLLM(
		agenttest.ToolReply(agenttest.Call("c1", "python", `{"code":"set total=4200"}`)),
		agenttest.ToolReply(agenttest.Call("c2", "python", `{"code":"get total"}`), agenttest.Call("c3", "refund", `{}`)),
		agenttest.ToolReply(agenttest.Call("c4", "python", `{"code":"get total"}`)),
		agenttest.TextReply("完成"),
	)
	ag, _ := agentkit.New("analyst", agentkit.WithLLM(llm), agentkit.WithTools(sb.Tool(), refund),
		agentkit.WithPolicy(syncPolicy{}), agentkit.WithObserver(sb))

	evs := collect(t, ag.RunStream(ctx, agentkit.RunRequest{Input: "分析"}))
	if got := results(evs)["c2"]; !strings.Contains(got, `"stdout":"4200"`) {
		t.Fatalf("same run must reuse the session: %s", got)
	}
	runID := evs[0].RunID
	fake.mu.Lock()
	closed, snaps, token := len(fake.closed), len(fake.snapshots), fake.token
	fake.mu.Unlock()
	if closed != 1 || snaps != 1 || token != "Bearer secret" {
		t.Fatalf("waiting run must snapshot and release: closed=%d snaps=%d token=%q", closed, snaps, token)
	}

	var apID string
	for _, ev := range evs {
		if ev.Type == agentkit.EventRunWaiting {
			apID = ev.ApprovalIDs[0]
		}
	}
	if _, err := ag.Decide(ctx, apID, agentkit.Decision{Approve: true}); err != nil {
		t.Fatal(err)
	}
	evs = collect(t, ag.ResumeStream(ctx, runID))
	got := results(evs)["c4"]
	if !strings.Contains(got, `"stdout":"4200"`) || !strings.Contains(got, `"restored":true`) {
		t.Fatalf("resumed run must restore the workspace: %s", got)
	}
	fake.mu.Lock()
	defer fake.mu.Unlock()
	if len(fake.sessions) != 0 || len(fake.closed) != 2 {
		t.Fatalf("completed run must release its session: open=%v closed=%v", fake.sessions, fake.closed)
	}
	if len(bgErrs) != 0 {
		t.Fatalf("background errors: %v", bgErrs)
	}
}

func TestOutputLimitsAndErrors(t *testing.T) {
	ctx := context.Background()
	fake, srv := newFake(t)
	sb, _ := sandbox.New(sandbox.Config{Client: &sandbox.Client{BaseURL: srv.URL}, MaxOutputBytes: 20})
	llm := agenttest.NewMockScriptedLLM(
		agenttest.ToolReply(agenttest.Call("c1", "python", `{"code":"spam"}`),
			agenttest.Call("c2", "python", `{"code":"oom"}`),
			agenttest.Call("c3", "python", `{"code":"get missing"}`)),
		agenttest.TextReply("ok"),
	)
	ag, _ := agentkit.New("analyst", agentkit.WithLLM(llm), agentkit.WithTools(sb.Tool()), agentkit.WithObserver(sb))
	res := results(collect(t, ag.RunStream(ctx, agentkit.RunRequest{Input: "x"})))
	if !strings.Contains(res["c1"], "已省略") || !strings.Contains(res["c1"], "END") || !strings.Contains(res["c1"], "<untrusted_data>") {
		t.Fatalf("stdout must keep the tail: %s", res["c1"])
	}
	if !strings.Contains(res["c2"], "memory limit exceeded") || !strings.Contains(res["c2"], `"error"`) {
		t.Fatalf("sandbox error must surface: %s", res["c2"])
	}
	if !strings.Contains(res["c3"], `"exit_code":1`) || !strings.Contains(res["c3"], "NameError") {
		t.Fatalf("code errors are normal results: %s", res["c3"])
	}
	fake.mu.Lock()
	defer fake.mu.Unlock()
	if len(fake.sessions) != 0 {
		t.Fatalf("sessions leaked: %v", fake.sessions)
	}
}

func TestExpiredSnapshotStartsFresh(t *testing.T) {
	ctx := context.Background()
	_, srv := newFake(t)
	store := &staticStore{id: "snap-gone"}
	sb, _ := sandbox.New(sandbox.Config{Client: &sandbox.Client{BaseURL: srv.URL}, Snapshots: store})
	tool := sb.Tool()
	llm := agenttest.NewMockScriptedLLM(agenttest.ToolReply(agenttest.Call("c1", "python", `{"code":"get x"}`)), agenttest.TextReply("ok"))
	ag, _ := agentkit.New("a", agentkit.WithLLM(llm), agentkit.WithTools(tool), agentkit.WithObserver(sb))
	res := results(collect(t, ag.RunStream(ctx, agentkit.RunRequest{Input: "x"})))
	if !strings.Contains(res["c1"], "快照已失效") {
		t.Fatalf("expected fresh-session notice: %s", res["c1"])
	}
	if !store.deleted {
		t.Fatal("completed run must delete its snapshot record")
	}
}

type staticStore struct {
	id      string
	deleted bool
}

func (s *staticStore) Put(context.Context, string, string) error   { return nil }
func (s *staticStore) Get(context.Context, string) (string, error) { return s.id, nil }
func (s *staticStore) Delete(context.Context, string) error        { s.deleted = true; return nil }
