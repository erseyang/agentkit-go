package agentkit

import (
	"context"
	"encoding/json"
	"fmt"
	"strings"

	"go.qbxhub.com/agentkit-go/app/runner"
	"go.qbxhub.com/agentkit-go/domain/conversation"
	"go.qbxhub.com/agentkit-go/internal/schema"
	"go.qbxhub.com/agentkit-go/port"
)

// GenerateOption 配置 Generate。
type GenerateOption func(*generateOptions)

type generateOptions struct {
	maxRetries int
	name       string
}

// WithMaxRetries 设置降级模式下的校验重试次数（默认 2）。
func WithMaxRetries(n int) GenerateOption { return func(o *generateOptions) { o.maxRetries = n } }

// WithSchemaName 设置 json_schema 名称（默认 "output"）。
func WithSchemaName(name string) GenerateOption { return func(o *generateOptions) { o.name = name } }

// Generate 让 Agent 输出强类型结果 T。
//
// 模型支持原生 json_schema 时直接使用；否则降级为提示词约束 + 解析校验重试。
func Generate[T any](ctx context.Context, a *Agent, req RunRequest, opts ...GenerateOption) (T, error) {
	var zero T
	o := generateOptions{maxRetries: 2, name: "output"}
	for _, opt := range opts {
		opt(&o)
	}
	sch, err := schema.For[T]()
	if err != nil {
		return zero, err
	}

	msgs := req.messages()
	rreq := runner.Request{Principal: req.Principal}
	native := a.runner.Config().LLM.Capabilities().NativeJSONSchema
	if native {
		rreq.ResponseFormat = &port.ResponseFormat{Name: o.name, Schema: sch, Strict: true}
	} else {
		msgs = append(msgs, conversation.NewText(conversation.RoleUser,
			"请只输出一个符合下列 JSON Schema 的 JSON 对象，不要输出任何其他文字：\n"+string(sch)))
	}

	var lastErr error
	for attempt := 0; attempt <= o.maxRetries; attempt++ {
		rreq.Messages = msgs
		res, err := collect(a.runner.Stream(ctx, rreq))
		if err != nil {
			return zero, err
		}
		text := res.Text()
		var out T
		if err := json.Unmarshal([]byte(extractJSON(text)), &out); err == nil {
			// TODO(M1): 按 Schema 校验 required / enum 等约束。
			return out, nil
		} else {
			lastErr = err
		}
		if native {
			break
		}
		msgs = append(msgs,
			conversation.NewText(conversation.RoleAssistant, text),
			conversation.NewText(conversation.RoleUser, fmt.Sprintf("上面的输出无法解析为合法 JSON（%v），请重新只输出 JSON。", lastErr)),
		)
	}
	return zero, fmt.Errorf("agentkit: structured output: %w", lastErr)
}

// extractJSON 去掉模型常见的 ```json 代码块包裹。
func extractJSON(s string) string {
	s = strings.TrimSpace(s)
	if strings.HasPrefix(s, "```") {
		s = strings.TrimPrefix(s, "```")
		s = strings.TrimPrefix(s, "json")
		s = strings.TrimSuffix(strings.TrimSpace(s), "```")
	}
	return strings.TrimSpace(s)
}
