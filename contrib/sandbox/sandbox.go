// Package sandbox 是远程 Python 数据分析沙箱的客户端与 agentkit 工具。
//
// 沙箱服务由部署方提供（推荐 K8s 独立节点池上的 gVisor runsc 预热池）：默认断网、
// 不注入凭证，只能通过预签名 URL 读取输入文件（如 sqltool 导出的结果）。本包只依赖
// 标准库，按下面的 HTTP 协议访问服务：
//
//	POST   /v1/sessions                     {"snapshot_id"?}          → {"session_id"}
//	POST   /v1/sessions/{id}/execute        {"code","files","timeout_ms"} → ExecResult
//	POST   /v1/sessions/{id}/snapshot                                  → {"snapshot_id"}
//	DELETE /v1/sessions/{id}
//
// 同一运行内的多次执行复用同一个沙箱会话（变量与工作区文件保留）。运行挂起等待
// 审批时，Tool 作为 Observer 收到 run_waiting，快照工作区并释放沙箱；恢复后第一次
// 执行时从快照重建。运行结束（完成 / 失败 / 取消 / 过期）时释放沙箱并丢弃快照。
package sandbox

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"strings"
	"time"
)

// File 是交给沙箱的输入文件（只读，通过预签名 URL 下载）。
type File struct {
	Name string `json:"name"`
	URL  string `json:"url"`
}

// OutputFile 是沙箱生成的文件（图表、处理后的数据等）。
type OutputFile struct {
	Name string `json:"name"`
	URL  string `json:"url,omitempty"`
	Size int64  `json:"size"`
}

// ExecRequest 是一次代码执行请求。
type ExecRequest struct {
	Code      string `json:"code"`
	Files     []File `json:"files,omitempty"`
	TimeoutMS int64  `json:"timeout_ms,omitempty"`
}

// ExecResult 是执行结果。
type ExecResult struct {
	Stdout   string       `json:"stdout"`
	Stderr   string       `json:"stderr"`
	ExitCode int          `json:"exit_code"`
	Files    []OutputFile `json:"files,omitempty"`
	// Error 是沙箱层面的错误（超时、内存超限等），不同于代码本身的异常输出。
	Error string `json:"error,omitempty"`
}

// Client 是沙箱服务的 HTTP 客户端，并发安全。
type Client struct {
	// BaseURL 是沙箱服务地址，如 http://sandbox.internal:8080。
	BaseURL string
	// Token 可选：以 Bearer 方式发送。
	Token string
	// HTTP 为空时使用 http.DefaultClient。
	HTTP *http.Client
}

// APIError 是沙箱服务返回的非 2xx 响应。
type APIError struct {
	Status int
	Body   string
}

func (e *APIError) Error() string { return fmt.Sprintf("sandbox: http %d: %s", e.Status, e.Body) }

// ErrSnapshotNotFound 表示快照已失效（服务端返回 404 / 410）。
var ErrSnapshotNotFound = errors.New("sandbox: snapshot not found")

// CreateSession 创建会话；snapshotID 非空时从快照恢复工作区。
func (c *Client) CreateSession(ctx context.Context, snapshotID string) (string, error) {
	var out struct {
		SessionID string `json:"session_id"`
	}
	body := map[string]string{}
	if snapshotID != "" {
		body["snapshot_id"] = snapshotID
	}
	err := c.do(ctx, http.MethodPost, "/v1/sessions", body, &out)
	var api *APIError
	if snapshotID != "" && errors.As(err, &api) && (api.Status == http.StatusNotFound || api.Status == http.StatusGone) {
		return "", fmt.Errorf("%w: %s", ErrSnapshotNotFound, snapshotID)
	}
	if err == nil && out.SessionID == "" {
		err = errors.New("sandbox: empty session_id")
	}
	return out.SessionID, err
}

// Execute 在会话中执行代码。
func (c *Client) Execute(ctx context.Context, sessionID string, req ExecRequest) (*ExecResult, error) {
	var out ExecResult
	if err := c.do(ctx, http.MethodPost, "/v1/sessions/"+url.PathEscape(sessionID)+"/execute", req, &out); err != nil {
		return nil, err
	}
	return &out, nil
}

// Snapshot 快照会话工作区。
func (c *Client) Snapshot(ctx context.Context, sessionID string) (string, error) {
	var out struct {
		SnapshotID string `json:"snapshot_id"`
	}
	err := c.do(ctx, http.MethodPost, "/v1/sessions/"+url.PathEscape(sessionID)+"/snapshot", nil, &out)
	return out.SnapshotID, err
}

// Close 释放会话。
func (c *Client) Close(ctx context.Context, sessionID string) error {
	return c.do(ctx, http.MethodDelete, "/v1/sessions/"+url.PathEscape(sessionID), nil, nil)
}

func (c *Client) do(ctx context.Context, method, path string, in, out any) error {
	var body io.Reader
	if in != nil {
		b, err := json.Marshal(in)
		if err != nil {
			return err
		}
		body = bytes.NewReader(b)
	}
	req, err := http.NewRequestWithContext(ctx, method, strings.TrimRight(c.BaseURL, "/")+path, body)
	if err != nil {
		return err
	}
	if in != nil {
		req.Header.Set("Content-Type", "application/json")
	}
	if c.Token != "" {
		req.Header.Set("Authorization", "Bearer "+c.Token)
	}
	hc := c.HTTP
	if hc == nil {
		hc = http.DefaultClient
	}
	resp, err := hc.Do(req)
	if err != nil {
		return fmt.Errorf("sandbox: %w", err)
	}
	defer resp.Body.Close()
	if resp.StatusCode/100 != 2 {
		b, _ := io.ReadAll(io.LimitReader(resp.Body, 4096))
		return &APIError{Status: resp.StatusCode, Body: strings.TrimSpace(string(b))}
	}
	if out == nil {
		_, _ = io.Copy(io.Discard, resp.Body)
		return nil
	}
	if err := json.NewDecoder(resp.Body).Decode(out); err != nil {
		return fmt.Errorf("sandbox: decode response: %w", err)
	}
	return nil
}

// SnapshotStore 保存挂起运行的快照 ID。多副本部署时应换成共享存储，
// 保证在另一个实例上恢复的运行能找到快照。
type SnapshotStore interface {
	Put(ctx context.Context, runID, snapshotID string) error
	// Get 返回快照 ID，不存在时返回空串。
	Get(ctx context.Context, runID string) (string, error)
	Delete(ctx context.Context, runID string) error
}

func timeoutMS(d time.Duration) int64 { return d.Milliseconds() }
