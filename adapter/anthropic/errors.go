package anthropic

import (
	"encoding/json"
	"net/http"
	"strings"

	"go.qbxhub.com/agentkit-go/adapter/internal/llmhttp"
	"go.qbxhub.com/agentkit-go/port"
)

type wireError struct {
	Type    string `json:"type"`
	Message string `json:"message"`
	Details struct {
		ErrorCode string `json:"error_code"`
	} `json:"details"`
}

// parseError 解析 HTTP 错误响应。
func parseError(status int, h http.Header, body []byte) *port.ProviderError {
	var env struct {
		Error     wireError `json:"error"`
		RequestID string    `json:"request_id"`
	}
	_ = json.Unmarshal(body, &env) // 网关返回的非 JSON 错误体按状态码处理
	if env.Error.Message == "" {
		env.Error.Message = llmhttp.Snippet(body)
	}
	pe := env.Error.unified(status)
	pe.RequestID = env.RequestID
	if pe.RequestID == "" {
		pe.RequestID = h.Get("request-id")
	}
	switch h.Get("x-should-retry") { // 官方约定：存在时以它为准
	case "true":
		pe.Retryable = true
	case "false":
		pe.Retryable = false
	}
	return pe
}

// unified 转换为统一错误。error.type 比状态码更准确（如 500 也可能是 timeout_error），
// 且响应流中的错误没有状态码，因此优先按 type 归类。
func (e wireError) unified(status int) *port.ProviderError {
	pe := &port.ProviderError{Provider: provider, StatusCode: status, Code: e.Type, Message: e.Message}
	if e.Details.ErrorCode != "" {
		pe.Code = e.Details.ErrorCode
	}
	effective := status
	switch e.Type {
	case "authentication_error", "billing_error", "permission_error":
		effective = http.StatusForbidden
	case "not_found_error":
		effective = http.StatusNotFound
	case "conflict_error":
		effective = http.StatusConflict
	case "rate_limit_error":
		effective = http.StatusTooManyRequests
	case "timeout_error":
		effective = http.StatusGatewayTimeout
	case "api_error", "overloaded_error":
		effective = http.StatusInternalServerError
	case "invalid_request_error", "request_too_large":
		if status == http.StatusOK {
			effective = http.StatusBadRequest
		}
	default:
		if status == http.StatusOK {
			effective = http.StatusInternalServerError
		}
	}
	pe.Kind, pe.Retryable = llmhttp.Classify(effective)
	msg := strings.ToLower(e.Message)
	switch {
	case pe.Kind == port.ErrorBadRequest && (strings.Contains(msg, "prompt is too long") || strings.Contains(msg, "context window")):
		pe.Kind, pe.Retryable = port.ErrorContextLength, false
	case e.Details.ErrorCode == "enforced_spend_limit_reached": // 达到月度上限，等待无效
		pe.Retryable = false
	}
	return pe
}
