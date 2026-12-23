package gemini

import (
	"encoding/json"
	"net/http"
	"strings"
	"time"

	"go.qbxhub.com/agentkit-go/adapter/internal/llmhttp"
	"go.qbxhub.com/agentkit-go/port"
)

type wireError struct {
	Code    int    `json:"code"`
	Message string `json:"message"`
	Status  string `json:"status"`
	Details []struct {
		Reason     string `json:"reason"`     // google.rpc.ErrorInfo
		RetryDelay string `json:"retryDelay"` // google.rpc.RetryInfo，如 "34s"
	} `json:"details"`
}

func parseError(status int, _ http.Header, body []byte) *port.ProviderError {
	var env struct {
		Error wireError `json:"error"`
	}
	_ = json.Unmarshal(body, &env) // 网关返回的非 JSON 错误体按状态码处理
	if env.Error.Message == "" {
		env.Error.Message = llmhttp.Snippet(body)
	}
	return env.Error.unified(status)
}

// unified 转换为统一错误。响应流中的错误 HTTP 状态码为 200，此时用错误体中的 code 归类。
func (e wireError) unified(status int) *port.ProviderError {
	pe := &port.ProviderError{Provider: provider, StatusCode: status, Code: e.Status, Message: e.Message}
	effective := status
	if status == http.StatusOK {
		if effective = e.Code; effective < 400 {
			effective = http.StatusInternalServerError
		}
	}
	pe.Kind, pe.Retryable = llmhttp.Classify(effective)
	for _, d := range e.Details {
		if d.Reason != "" {
			pe.Code = d.Reason
		}
		if d.Reason == "API_KEY_INVALID" { // 无效密钥返回的是 400
			pe.Kind, pe.Retryable = port.ErrorAuth, false
		}
		if v, err := time.ParseDuration(d.RetryDelay); err == nil && v > 0 {
			pe.RetryAfter = v
		}
	}
	// 上下文过长没有专用错误码，且官方文档把它列在 500 下，只能匹配错误信息。
	msg := strings.ToLower(e.Message)
	if pe.Kind == port.ErrorBadRequest || pe.Kind == port.ErrorServer {
		if strings.Contains(msg, "context is too long") ||
			strings.Contains(msg, "token count") && strings.Contains(msg, "exceeds") {
			pe.Kind, pe.Retryable = port.ErrorContextLength, false
		}
	}
	return pe
}
