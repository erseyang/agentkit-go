// Package llmhttp 是各厂商适配器共用的 HTTP / SSE 传输层：发送请求、读取事件流、
// 把各种失败统一为 *port.ProviderError。
//
// 新增厂商适配器时，只需实现请求构造、事件解析与错误体解析，其余复用本包。
package llmhttp

import (
	"bufio"
	"bytes"
	"context"
	"crypto/sha256"
	"crypto/tls"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"strconv"
	"strings"
	"time"

	"go.qbxhub.com/agentkit-go/port"
)

// maxEvent 是单个 SSE 事件行的上限。
const maxEvent = 32 << 20

// Endpoint 描述一个厂商接口的发送方式。
type Endpoint struct {
	Provider string
	Client   *http.Client
	// ParseError 把非 2xx 响应转换为统一错误；Provider、StatusCode、RetryAfter 由本包补全。
	ParseError func(status int, h http.Header, body []byte) *port.ProviderError
}

// StreamClient 返回流式调用的默认客户端：不设整体超时（由 ctx 控制），响应头超时 2 分钟。
func StreamClient() *http.Client {
	tr := http.DefaultTransport.(*http.Transport).Clone()
	tr.ResponseHeaderTimeout = 2 * time.Minute
	return &http.Client{Transport: tr}
}

// Post 发送 JSON 请求，只在 2xx 时返回响应（调用方负责关闭 Body）。失败时返回 *port.ProviderError。
func (e Endpoint) Post(ctx context.Context, url string, body []byte, headers ...map[string]string) (*http.Response, error) {
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, url, bytes.NewReader(body))
	if err != nil {
		return nil, BadRequest(e.Provider, err)
	}
	req.Header.Set("Content-Type", "application/json")
	for _, hs := range headers {
		for k, v := range hs {
			req.Header.Set(k, v)
		}
	}
	resp, err := e.Client.Do(req)
	if err != nil {
		return nil, Transport(ctx, e.Provider, err)
	}
	if resp.StatusCode/100 == 2 {
		return resp, nil
	}
	defer resp.Body.Close()
	b, _ := io.ReadAll(io.LimitReader(resp.Body, 64<<10)) // 读取失败时仍按状态码分类
	pe := e.ParseError(resp.StatusCode, resp.Header, b)
	pe.Provider, pe.StatusCode = e.Provider, resp.StatusCode
	if d := RetryAfter(resp.Header, time.Now()); d > 0 {
		pe.RetryAfter = d
	}
	return nil, pe
}

// PostJSON 发送请求并把响应体解码到 out。
func (e Endpoint) PostJSON(ctx context.Context, url string, body []byte, out any, headers ...map[string]string) error {
	resp, err := e.Post(ctx, url, body, headers...)
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	b, err := io.ReadAll(io.LimitReader(resp.Body, 64<<20))
	if err != nil {
		return Transport(ctx, e.Provider, err)
	}
	if err := json.Unmarshal(b, out); err != nil {
		return Malformed(e.Provider, err)
	}
	return nil
}

// Stream 运行一次流式调用：body 通过 emit 推送增量，emit 返回 false 表示消费端已停止，
// body 应立即返回。body 返回的错误会被统一为 *port.ProviderError 并标记 Partial。
func Stream(ctx context.Context, provider string, yield func(port.ChatChunk, error) bool,
	body func(emit func(port.ChatChunk) bool) error) {
	emitted, stopped := false, false
	err := body(func(ch port.ChatChunk) bool {
		if stopped {
			return false
		}
		// 只含用量或结束原因的 chunk 不算输出。
		emitted = emitted || ch.TextDelta != "" || ch.ReasoningDelta != "" || len(ch.ToolCalls) > 0
		stopped = !yield(ch, nil)
		return !stopped
	})
	if err == nil || stopped {
		return
	}
	var pe *port.ProviderError
	if !errors.As(err, &pe) {
		pe = Transport(ctx, provider, err)
	}
	pe.Partial = emitted
	yield(port.ChatChunk{}, pe)
}

// ReadSSE 逐个读取 data 行交给 fn；fn 返回 false 时停止。流正常结束返回 nil。
func ReadSSE(r io.Reader, fn func(data string) (bool, error)) error {
	sc := bufio.NewScanner(r)
	sc.Buffer(make([]byte, 0, 64<<10), maxEvent)
	for sc.Scan() {
		data, ok := strings.CutPrefix(sc.Text(), "data:")
		if !ok {
			continue // 空行、注释（:keep-alive）、event: 等
		}
		if data = strings.TrimSpace(data); data == "" {
			continue
		}
		if more, err := fn(data); err != nil || !more {
			return err
		}
	}
	return sc.Err()
}

// ---- 错误构造 ----

// Classify 按 HTTP 状态码给出默认类别与是否可重试。
func Classify(status int) (port.ErrorKind, bool) {
	switch status {
	case http.StatusUnauthorized, http.StatusPaymentRequired, http.StatusForbidden:
		return port.ErrorAuth, false
	case http.StatusNotFound:
		return port.ErrorNotFound, false
	case http.StatusRequestTimeout, http.StatusGatewayTimeout:
		return port.ErrorTimeout, true
	case http.StatusConflict:
		return port.ErrorBadRequest, true
	case http.StatusTooManyRequests:
		return port.ErrorRateLimited, true
	}
	if status >= 500 {
		return port.ErrorServer, true
	}
	return port.ErrorBadRequest, false
}

// BadRequest 表示请求在发出前就不合法。
func BadRequest(provider string, err error) *port.ProviderError {
	return &port.ProviderError{Provider: provider, Kind: port.ErrorBadRequest, Err: err}
}

// Malformed 表示收到了 2xx 响应但无法解析。
func Malformed(provider string, err error) *port.ProviderError {
	return &port.ProviderError{Provider: provider, StatusCode: http.StatusOK, Kind: port.ErrorServer, Retryable: true,
		Err: fmt.Errorf("malformed response: %w", err)}
}

// Truncated 表示响应流在给出结束标志前断开。
func Truncated(provider string) *port.ProviderError {
	return &port.ProviderError{Provider: provider, StatusCode: http.StatusOK, Kind: port.ErrorNetwork, Retryable: true,
		Err: fmt.Errorf("stream ended unexpectedly: %w", io.ErrUnexpectedEOF)}
}

// Transport 把连接、读取过程中的错误归类为取消、超时或网络错误。
func Transport(ctx context.Context, provider string, err error) *port.ProviderError {
	pe := &port.ProviderError{Provider: provider, Kind: port.ErrorNetwork, Retryable: true, Err: err}
	if ce := ctx.Err(); ce != nil {
		pe.Retryable = false
		if !errors.Is(err, ce) {
			pe.Err = fmt.Errorf("%w: %w", ce, err)
		}
		pe.Kind = port.ErrorCanceled
		if errors.Is(ce, context.DeadlineExceeded) {
			pe.Kind = port.ErrorTimeout
		}
		return pe
	}
	var ne net.Error
	var cert *tls.CertificateVerificationError
	switch {
	case errors.As(err, &cert):
		pe.Retryable = false // 证书问题重试无效
	case errors.As(err, &ne) && ne.Timeout():
		pe.Kind = port.ErrorTimeout
	}
	return pe
}

// RetryAfter 解析 Retry-After 响应头（秒数或 HTTP 日期）。
func RetryAfter(h http.Header, now time.Time) time.Duration {
	v := strings.TrimSpace(h.Get("Retry-After"))
	if v == "" {
		return 0
	}
	if s, err := strconv.ParseFloat(v, 64); err == nil {
		if s > 0 && s < 1e9 {
			return time.Duration(s * float64(time.Second))
		}
		return 0
	}
	if t, err := http.ParseTime(v); err == nil && t.After(now) {
		return t.Sub(now)
	}
	return 0
}

// Snippet 截取无法解析的错误体，用作错误信息。
func Snippet(body []byte) string {
	s := strings.TrimSpace(string(body))
	if len(s) > 512 {
		s = strings.ToValidUTF8(s[:512], "") + "…"
	}
	return s
}

// ---- 请求构造 ----

// TextSum 返回正文摘要。适配器把它与签名一起保存，回传前比对，
// 以发现正文已被裁剪、脱敏或改写（此时签名不再适用）。
func TextSum(s string) string {
	sum := sha256.Sum256([]byte(s))
	return hex.EncodeToString(sum[:8])
}

// ObjectArgs 返回可作为 JSON 对象发送的工具参数。历史中的参数可能为空、被截断或不是对象
// （如其他厂商的模型输出了非法 JSON），而部分厂商只接受对象：此时原文放入 INVALID_JSON 字段。
func ObjectArgs(raw json.RawMessage) json.RawMessage {
	t := bytes.TrimSpace(raw)
	if len(t) == 0 || bytes.Equal(t, []byte("null")) {
		return json.RawMessage(`{}`)
	}
	if t[0] == '{' && json.Valid(t) {
		return t
	}
	b, _ := json.Marshal(map[string]string{"INVALID_JSON": string(raw)})
	return b
}
