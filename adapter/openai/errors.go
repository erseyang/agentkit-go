package openai

import (
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"strconv"
	"strings"

	"go.qbxhub.com/agentkit-go/adapter/internal/llmhttp"
	"go.qbxhub.com/agentkit-go/port"
)

// provider 是本适配器在 port.ProviderError 中的厂商标识。
const provider = "openai"

// 可用 errors.Is 判别的错误类别。跨厂商的代码请改用 port.ErrorKind 与 port.ProviderError。
var (
	ErrAuth          = errors.New("openai: authentication failed")
	ErrRateLimited   = errors.New("openai: rate limited")
	ErrBadRequest    = errors.New("openai: bad request")
	ErrNotFound      = errors.New("openai: not found")
	ErrContextLength = errors.New("openai: context length exceeded")
	ErrServer        = errors.New("openai: server error")
)

// APIError 是厂商返回的错误，作为 port.ProviderError 的底层错误给出，用 errors.As 取出。
type APIError struct {
	StatusCode int
	Type       string
	Code       string
	Message    string
}

func (e *APIError) Error() string {
	var b strings.Builder
	fmt.Fprintf(&b, "openai: status %d", e.StatusCode)
	if e.Code != "" {
		fmt.Fprintf(&b, " [%s]", e.Code)
	}
	if e.Message != "" {
		b.WriteString(": " + e.Message)
	}
	return b.String()
}

// Retryable 报告是否值得重试（限流与服务端错误）。
func (e *APIError) Retryable() bool {
	return e.StatusCode == http.StatusTooManyRequests || e.StatusCode >= 500
}

// Is 让 errors.Is(err, ErrRateLimited) 等判别生效。
func (e *APIError) Is(target error) bool {
	switch target {
	case ErrContextLength:
		return e.Code == "context_length_exceeded" || strings.Contains(strings.ToLower(e.Message), "context length")
	case ErrAuth:
		return e.StatusCode == http.StatusUnauthorized || e.StatusCode == http.StatusForbidden
	case ErrRateLimited:
		return e.StatusCode == http.StatusTooManyRequests
	case ErrNotFound:
		return e.StatusCode == http.StatusNotFound
	case ErrBadRequest:
		return e.StatusCode == http.StatusBadRequest || e.StatusCode == http.StatusUnprocessableEntity
	case ErrServer:
		return e.StatusCode >= 500
	}
	return false
}

type wireErrorBody struct {
	Message string          `json:"message"`
	Type    string          `json:"type"`
	Code    json.RawMessage `json:"code"` // 有的厂商是字符串，有的是数字
}

func (w *wireErrorBody) codeString() string {
	var s string
	if json.Unmarshal(w.Code, &s) == nil {
		return s
	}
	return strings.Trim(string(w.Code), `"`)
}

// newAPIError 解析错误响应体并转换为统一错误。
func newAPIError(status int, _ http.Header, body []byte) *port.ProviderError {
	return parseAPIError(status, body).unified()
}

// unified 转换为统一错误，保留 e 供 errors.Is / errors.As 使用。
func (e *APIError) unified() *port.ProviderError {
	pe := &port.ProviderError{Provider: provider, StatusCode: e.StatusCode, Code: e.Code, Message: e.Message, Err: e}
	if pe.Code == "" {
		pe.Code = e.Type
	}
	status := e.StatusCode
	if status == http.StatusOK { // 响应流中的错误：没有状态码可用，从错误码推断
		status = streamErrorStatus(e)
	}
	pe.Kind, pe.Retryable = llmhttp.Classify(status)
	switch {
	case e.Is(ErrContextLength):
		pe.Kind, pe.Retryable = port.ErrorContextLength, false
	case e.Code == "insufficient_quota": // 余额或额度用尽，等待无效
		pe.Retryable = false
	}
	return pe
}

func streamErrorStatus(e *APIError) int {
	if n, err := strconv.Atoi(e.Code); err == nil && n >= 400 && n < 600 {
		return n
	}
	s := e.Type + " " + e.Code
	switch {
	case strings.Contains(s, "rate_limit"), strings.Contains(s, "insufficient_quota"):
		return http.StatusTooManyRequests
	case strings.Contains(s, "authentication"), strings.Contains(s, "invalid_api_key"):
		return http.StatusUnauthorized
	case strings.Contains(s, "invalid_request"):
		return http.StatusBadRequest
	}
	return http.StatusInternalServerError
}

func parseAPIError(status int, body []byte) *APIError {
	e := &APIError{StatusCode: status}
	var env struct {
		Error json.RawMessage `json:"error"`
	}
	if json.Unmarshal(body, &env) == nil && len(env.Error) > 0 {
		var w wireErrorBody
		if json.Unmarshal(env.Error, &w) == nil && w.Message != "" {
			e.Type, e.Code, e.Message = w.Type, w.codeString(), w.Message
			return e
		}
		var s string // Ollama 原生接口：{"error":"..."}
		if json.Unmarshal(env.Error, &s) == nil {
			e.Message = s
			return e
		}
	}
	e.Message = llmhttp.Snippet(body)
	return e
}
