package agentkit

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"strings"

	"go.qbxhub.com/agentkit-go/app/engine"
	"go.qbxhub.com/agentkit-go/domain/conversation"
	"go.qbxhub.com/agentkit-go/domain/run"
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
// 模型支持原生 json_schema 时直接使用；否则降级为提示词约束。两种模式下输出都会
// 按 T 的 JSON Schema 校验（required / enum / pattern 等），不通过时把具体问题
// 反馈给模型重试，最多重试 WithMaxRetries 次。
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
	validator, err := schema.Compile(sch)
	if err != nil {
		return zero, err
	}

	if req.SessionID != "" {
		return zero, errors.New("agentkit: Generate does not support SessionID; pass History instead")
	}
	msgs := append(append([]Message(nil), req.History...), req.input()...)
	sreq := engine.StartRequest{Principal: req.Principal}
	if a.runner.Config().LLM.Capabilities().NativeJSONSchema {
		sreq.ResponseFormat = &port.ResponseFormat{Name: o.name, Schema: sch, Strict: schema.StrictCompatible(sch)}
	} else {
		msgs = append(msgs, conversation.NewText(conversation.RoleUser,
			"请只输出一个符合下列 JSON Schema 的 JSON 对象，不要输出任何其他文字：\n"+string(sch)))
	}

	var lastErr error
	for attempt := 0; attempt <= o.maxRetries; attempt++ {
		sreq.History = msgs
		res, err := collect(a.engine.Stream(ctx, sreq))
		if err != nil {
			return zero, err
		}
		if res.Status != run.StatusCompleted {
			return zero, fmt.Errorf("agentkit: structured output: run is %s, waiting for approvals %v", res.Status, res.ApprovalIDs)
		}
		text := res.Text()
		raw := []byte(extractJSON(text))
		var out T
		if lastErr = validator.Validate(raw); lastErr == nil {
			if lastErr = json.Unmarshal(raw, &out); lastErr == nil {
				return out, nil
			}
		}
		msgs = append(msgs,
			conversation.NewText(conversation.RoleAssistant, text),
			conversation.NewText(conversation.RoleUser, fmt.Sprintf("上面的输出不符合要求：%v。请修正后只输出 JSON。", lastErr)),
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
