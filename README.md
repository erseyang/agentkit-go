# agentkit-go

面向 Go 高并发后台服务的通用生产级 AI Agent 开发框架。

- Module：`go.qbxhub.com/agentkit-go`（根包 `package agentkit`）
- 根模块**零第三方依赖**，需要外部依赖的适配器拆分到 `contrib/*` 独立子模块
- 轻量 DDD + 六边形架构：`domain` ← `port` ← `app` ← `adapter / contrib`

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
| `app/` | 应用用例：`runner`（ReAct 循环） |
| `adapter/` | 零依赖适配器：`openai`（OpenAI 兼容流式接口，含 Ollama）、`slogobs` |
| `internal/` | `schema`（反射推导 JSON Schema） |
| `agenttest/` | 测试替身：`MockScriptedLLM` 等 |
| `examples/` | 示例程序 |
| `scripts/check_deps.sh` | CI 门禁：零依赖 + 分层依赖方向 |

目录只包含已实现的代码；后续能力（见下方进度）的包会随实现一起加入。

## 当前进度

| 里程碑 | 状态 |
| :--- | :--- |
| M1 最小可用内核 | 已完成：多模态消息模型、Schema 推导与校验（工具参数、`Generate[T]` 输出）、ReAct 循环（并发工具 / 共享预算 / 错误熔断）、OpenAI 兼容流式适配器、`CanUse` 权限过滤、`slogobs`、`MockScriptedLLM`；对真实模型的验证见 `make ollama-test` |
| M1.5 语音转写 | `domain/speech`、`AlignSpeakers` 与转写端口已就绪；音频重采样、转写会话层、千问适配器待开发 |
| M2 运行实体与审批 | 领域模型（Run 状态机、Approval、Session 乐观锁）与端口已定义；后台运行与断线续读（`Start` / `Subscribe`）、审批恢复（`Resume`）、子 Agent、内存仓储待开发 |
| M3 上下文与 Skill | 待开发：动静分离组装、三级压缩、版本化 Skill 与 `load_skill` |
| M4 生态与质量 | 待开发：`contrib/*` 子模块（OpenAI 语音、SQL、沙箱、OTel、MCP、评测） |
| M5 实时语音对话 | 待开发 |

## 开发

```bash
make ci          # gofmt + vet + 依赖门禁 + 示例编译 + race 测试
make integration # 真实调用外部 API 的测试（//go:build integration）
make ollama-test # 本地 Ollama（OpenAI 兼容接口）集成测试，未启动时自动跳过
```

### 测试配置

集成测试与示例通过环境变量配置，模板见 [.env.example](.env.example)：

```bash
cp .env.example .env   # .env 不会提交
```

`make integration` / `make ollama-test` 会自动加载 `.env`；直接 `go run` / `go test` 时先执行 `set -a; . ./.env; set +a`。

本地 Ollama 测试默认连接 `http://localhost:11434/v1`、模型 `qwen2.5:3b`，可在 `.env` 中用 `OLLAMA_BASE_URL` / `OLLAMA_MODEL` 覆盖：

```bash
ollama pull qwen2.5:3b
make ollama-test
```
