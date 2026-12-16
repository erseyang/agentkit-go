package openai

import (
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"strings"
)

// 可用 errors.Is 判别的错误类别。
var (
	ErrAuth          = errors.New("openai: authentication failed")
	ErrRateLimited   = errors.New("openai: rate limited")
	ErrBadRequest    = errors.New("openai: bad request")
	ErrNotFound      = errors.New("openai: not found")
	ErrContextLength = errors.New("openai: context length exceeded")
	ErrServer        = errors.New("openai: server error")
)

// APIError 是厂商返回的错误。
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

func newAPIError(status int, body []byte) *APIError {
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
	e.Message = strings.TrimSpace(string(body))
	if len(e.Message) > 512 {
		e.Message = e.Message[:512] + "…"
	}
	return e
}
