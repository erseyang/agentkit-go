package agentkit

import (
	"context"
	"encoding/json"
	"fmt"

	"go.qbxhub.com/agentkit-go/domain/capability"
	"go.qbxhub.com/agentkit-go/internal/schema"
)

// ToolOption 配置 NewTool 创建的工具。
type ToolOption func(*funcTool)

// WithActionKind 设置动作风险级别（默认 ActionRead）。
func WithActionKind(k ActionKind) ToolOption { return func(t *funcTool) { t.kind = k } }

// Untrusted 标记该工具返回外部不可信数据。
func Untrusted() ToolOption { return func(t *funcTool) { t.untrusted = true } }

// BlockOnApproval 标记该工具触发 Sync 审批时主控必须等待结果（M2）。
func BlockOnApproval() ToolOption { return func(t *funcTool) { t.block = true } }

// NewTool 用强类型函数创建工具。In 的 JSON Schema 由反射推导，
// 支持 json / desc / enum Tag 与 JSONSchemaer 自定义类型。
//
// Out 为 string 时原样返回；为 ToolResponse 时直接使用；其余类型 JSON 序列化。
// 构造时 Schema 推导失败会 panic（属于编程错误）。
func NewTool[In, Out any](name, description string, fn func(ctx context.Context, in In) (Out, error), opts ...ToolOption) Tool {
	params, err := schema.For[In]()
	if err != nil {
		panic(fmt.Sprintf("agentkit: tool %q: %v", name, err))
	}
	t := &funcTool{
		spec: ToolSpec{Name: name, Description: description, Parameters: params},
		kind: ActionRead,
	}
	t.call = func(ctx context.Context, args json.RawMessage) (ToolResponse, error) {
		var in In
		if err := json.Unmarshal(args, &in); err != nil {
			return ToolResponse{}, fmt.Errorf("invalid arguments: %w", err)
		}
		out, err := fn(ctx, in)
		if err != nil {
			return ToolResponse{}, err
		}
		switch v := any(out).(type) {
		case ToolResponse:
			return v, nil
		case string:
			return ToolResponse{Content: v}, nil
		}
		b, err := json.Marshal(out)
		if err != nil {
			return ToolResponse{}, fmt.Errorf("marshal result: %w", err)
		}
		return ToolResponse{Content: string(b)}, nil
	}
	for _, o := range opts {
		o(t)
	}
	return t
}

type funcTool struct {
	spec      ToolSpec
	kind      ActionKind
	untrusted bool
	block     bool
	call      func(ctx context.Context, args json.RawMessage) (ToolResponse, error)
}

func (t *funcTool) Spec() ToolSpec        { return t.spec }
func (t *funcTool) Kind() ActionKind      { return t.kind }
func (t *funcTool) BlockOnApproval() bool { return t.block }

func (t *funcTool) Call(ctx context.Context, args json.RawMessage) (ToolResponse, error) {
	resp, err := t.call(ctx, args)
	if t.untrusted {
		resp.Untrusted = true
	}
	return resp, err
}

// IdempotencyKey 在工具实现中取出 run_id + tool_call_id 幂等键，业务写操作用它防重。
func IdempotencyKey(ctx context.Context) (string, bool) {
	info, ok := capability.CallInfoFrom(ctx)
	if !ok {
		return "", false
	}
	return info.IdempotencyKey(), true
}
