package port

import (
	"fmt"
	"strings"
	"time"
)

// ErrorKind 是模型服务错误的类别，各厂商适配器使用同一套取值。
//
// ErrorKind 自身实现 error，可直接用于 errors.Is：
//
//	if errors.Is(err, port.ErrorRateLimited) { ... }
type ErrorKind string

const (
	ErrorAuth          ErrorKind = "auth"           // 凭证无效、无权限或账户计费问题
	ErrorRateLimited   ErrorKind = "rate_limited"   // 限流或配额用尽
	ErrorBadRequest    ErrorKind = "bad_request"    // 请求不合法（含请求发出前的本地校验）
	ErrorNotFound      ErrorKind = "not_found"      // 模型或接口不存在
	ErrorContextLength ErrorKind = "context_length" // 输入超出模型上下文窗口
	ErrorServer        ErrorKind = "server"         // 厂商服务端错误、过载，或返回了无法使用的响应
	ErrorTimeout       ErrorKind = "timeout"        // 超时（本地截止时间、网络超时或厂商处理超时）
	ErrorNetwork       ErrorKind = "network"        // 连接失败或中途断开
	ErrorCanceled      ErrorKind = "canceled"       // 调用方取消了 ctx
)

// Error 实现 error，使类别可作为 errors.Is 的目标。
func (k ErrorKind) Error() string { return "provider error: " + string(k) }

// ProviderError 是模型服务（LLM、Embedder）适配器返回的统一错误，用 errors.As 取出。
//
// 是否换渠道重试由调用方决定，通常同时看两个字段：
//
//   - Partial 为 false：一个增量都没有产生，可以换渠道重试整个请求；
//   - Partial 为 true：调用方已收到部分输出，重试会产生重复内容，需要先丢弃已收到的部分。
type ProviderError struct {
	Provider string // 厂商标识，如 openai、anthropic、gemini
	// StatusCode 是 HTTP 状态码。0 表示没有收到响应；200 表示错误出现在响应流中。
	StatusCode int
	Kind       ErrorKind
	// Retryable 表示同一请求稍后在同一渠道重试是否有意义。
	// ctx 已取消或到期时为 false（沿用该 ctx 重试没有意义）。
	Retryable bool
	// RetryAfter 是厂商建议的等待时间，0 表示未给出。
	RetryAfter time.Duration
	// Partial 表示失败前已产生过至少一个增量（见类型说明）。
	Partial bool

	Code      string // 厂商错误码或错误类型原文
	Message   string // 厂商错误信息
	RequestID string // 厂商请求 ID，便于排查
	Err       error  // 底层错误，可为空
}

// Error 实现 error。
func (e *ProviderError) Error() string {
	var b strings.Builder
	b.WriteString(e.Provider)
	if e.StatusCode != 0 {
		fmt.Fprintf(&b, ": status %d", e.StatusCode)
	} else {
		b.WriteString(": " + string(e.Kind))
	}
	if e.Code != "" {
		fmt.Fprintf(&b, " [%s]", e.Code)
	}
	switch {
	case e.Message != "":
		b.WriteString(": " + e.Message)
	case e.Err != nil:
		b.WriteString(": " + e.Err.Error())
	}
	return b.String()
}

// Unwrap 返回底层错误（context.Canceled、io.ErrUnexpectedEOF、厂商自有错误类型等）。
func (e *ProviderError) Unwrap() error { return e.Err }

// Is 让 errors.Is(err, port.ErrorRateLimited) 等按类别判断生效。
func (e *ProviderError) Is(target error) bool {
	k, ok := target.(ErrorKind)
	return ok && k == e.Kind
}
