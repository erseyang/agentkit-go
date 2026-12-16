# agentkit-go

面向 Go 高并发后台服务的通用生产级 AI Agent 开发框架。

- Module：`go.qbxhub.com/agentkit-go`（根包 `package agentkit`）
- 根模块**零第三方依赖**，需要外部依赖的适配器拆分到 `contrib/*` 独立子模块
- 轻量 DDD + 六边形架构：`domain` ← `port` ← `app` ← `adapter / contrib`

设计文档见 [devdocs/agent_framework_spec.md](devdocs/agent_framework_spec.md)，研发计划见 [devdocs/build_plan.md](devdocs/build_plan.md)。

## 快速上手

```go
add := agentkit.NewTool("add", "两数相加",
	func(ctx context.Context, in struct{ A, B int }) (int, error) { return in.A + in.B, nil })

ag, err := agentkit.New("assistant",
	agentkit.WithLLM(openai.New(openai.Config{BaseURL: baseURL, APIKey: apiKey, Model: model})),
	agentkit.WithSystemPrompt("你是一个简洁的中文助手。"),
	agentkit.WithTools(add),
	agentkit.WithBudget(agentkit.Budget{MaxSteps: 12, MaxTokens: 32000}),
)

for ev, err := range ag.RunStream(ctx, agentkit.RunRequest{Input: "1+2=?"}) {
	// 处理事件；可随时 break，底层连接与协程会被释放
}

out, err := agentkit.Generate[Summary](ctx, ag, req) // 泛型结构化输出
```

## 目录结构

| 目录 | 说明 |
| :--- | :--- |
| `agentkit.go` / `alias.go` / `tool.go` / `structured.go` | 门面：`New`、`Option`、`RunStream`、`Run`、`NewTool`、`Generate[T]` 与类型别名 |
| `domain/` | 纯标准库领域模型：`run`、`approval`、`conversation`、`capability`、`speech` |
| `port/` | 端口：`LLM`、`Transcriber`、`PolicyEngine`、`EventSink`、`Observer`、`AuditLogger` 等 |
| `app/` | 应用用例：`runner`（ReAct 循环）、`resume`、`subagent`、`contextmgr`、`transcribe`、`realtime`、`projection` |
| `adapter/` | 零依赖适配器：`openai`、`memory`、`slogobs` |
| `internal/` | `schema`（反射推导 JSON Schema）、`audio` |
| `agenttest/` | 测试替身：`MockScriptedLLM` 等 |
| `examples/` | 示例程序 |
| `scripts/check_deps.sh` | CI 门禁：零依赖 + 分层依赖方向 |

## 当前进度

| 里程碑 | 状态 |
| :--- | :--- |
| M1 最小可用内核 | 进行中：消息模型、Schema 推导、ReAct 循环（并发工具 / 共享预算 / 错误熔断）、`Generate[T]`、`slogobs`、`MockScriptedLLM` 已就绪；`adapter/openai` 流式实现、参数 Schema 校验待完成 |
| M1.5 语音转写 | `domain/speech` 与 `AlignSpeakers` 已就绪，其余待开发 |
| M2 ~ M5 | 已建包与端口，待开发 |

## 开发

```bash
make ci          # gofmt + vet + 依赖门禁 + 示例编译 + race 测试
make integration # 真实调用外部 API 的测试（//go:build integration）
```
