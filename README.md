# agentkit-go

面向 Go 高并发后台服务的通用生产级 AI Agent 开发框架。

- Module：`go.qbxhub.com/agentkit-go`（根包 `package agentkit`）
- 根模块**零第三方依赖**，需要外部依赖的适配器拆分到 `contrib/*` 独立子模块
- 按业务分包的轻量 DDD：`core/` 下每个业务包内聚领域对象、仓储接口与内存实现，依赖方向为 `core` ← `port` ← `app` ← `adapter / contrib`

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

### 后台运行、断线续读与人工审批

```go
runID, err := ag.Start(ctx, agentkit.RunRequest{SessionID: sid, Input: query, Principal: user})
for ev, err := range ag.Subscribe(ctx, runID, lastSeq) { // 断线后从最后收到的 Seq 续读，空闲 15 秒一次心跳
	// ev.Type == agentkit.EventRunWaiting 时，运行挂起等待 ev.ApprovalIDs 审批
}

ap, err := ag.Decide(ctx, approvalID, agentkit.Decision{Approve: true, Approver: "boss"}) // Async 审批批准即执行
err = ag.Resume(ctx, runID) // Sync 审批全部决策后恢复，事件续写在原事件流上
```

风控在 `PolicyEngine.Evaluate` 中返回 `VerdictRequireApproval`：

- `ApprovalAsync`：生成待审单，模型收到单号后继续，运行不挂起。批准后框架以发起人身份执行工具。
- `ApprovalSync`：模型先收到占位结果。若后续步骤依赖该结果，模型调用内置的 `wait_for_approvals`，或工具声明了 `BlockOnApproval()`，运行随即挂起；`Resume` 后真实结果回注给模型。

子 Agent 用 `agentkit.AsSubAgentTool(child, "描述")` 挂到主控上，完整流程见 [examples/multi_agent_approval](examples/multi_agent_approval/main.go)。

运行实体默认保存在进程内存（各业务包内的 `Memory*` 实现）。多副本部署时，用 `WithStores` 换成共享存储，主从 Agent 树要使用同一组存储。

## 目录结构

| 目录 | 说明 |
| :--- | :--- |
| `agentkit.go` / `alias.go` / `tool.go` / `structured.go` | 门面：`New`、`Option`、`RunStream` / `Run`、`Start` / `Subscribe`、`Decide` / `Resume` / `Cancel`、`AsSubAgentTool`、`NewTool`、`Generate[T]` 与类型别名 |
| `core/run/` | 运行上下文：`Run` 聚合与状态机、事件、共享预算；`Repository` / `EventSink` 接口及 `MemoryRepository` / `MemoryEventSink` |
| `core/approval/` | 审批上下文：`Approval` 聚合（Sync / Async、TTL、执行结果）；`Repository` 接口及 `MemoryRepository` |
| `core/conversation/` | 会话上下文：多模态 `Message`、`Session` 轮次与等待标记；`SessionRepository` 接口及 `MemorySessionRepository` |
| `core/capability/` / `core/speech/` | 工具 / Skill 定义；语音转写领域模型与说话人对齐 |
| `port/` | 外部能力端口：`LLM`、`Transcriber`、`PolicyEngine`、`Observer`、`AuditLogger`、`Redactor`、`PrincipalCodec` 等 |
| `app/` | 应用用例：`runner`（ReAct 循环、审批单创建、`wait_for_approvals`）、`engine`（运行生命周期、续读、审批恢复、子 Agent、会话）、`projection`（事件 → 事件流 / 审计 / 观测） |
| `adapter/` | 零依赖适配器：`openai`（OpenAI 兼容流式接口，含 Ollama）、`slogobs` |
| `internal/` | `schema`（反射推导 JSON Schema）、`clone`（内存实现共用的深拷贝） |
| `agenttest/` | 测试替身：`MockScriptedLLM` 等 |
| `examples/` | 示例程序 |
| `scripts/check_deps.sh` | CI 门禁：零依赖 + 分层依赖方向 |

目录只包含已实现的代码；后续能力（见下方进度）的包会随实现一起加入。

## 当前进度

| 里程碑 | 状态 |
| :--- | :--- |
| M1 最小可用内核 | 已完成：多模态消息模型、Schema 推导与校验（工具参数、`Generate[T]` 输出）、ReAct 循环（并发工具 / 共享预算 / 错误熔断）、OpenAI 兼容流式适配器、`CanUse` 权限过滤、`slogobs`、`MockScriptedLLM`；对真实模型的验证见 `make ollama-test` |
| M1.5 语音转写 | `core/speech`、`AlignSpeakers` 与转写端口已就绪；音频重采样、转写会话层、千问适配器待开发 |
| M2 运行实体与审批 | 已完成：Run / Approval / Session 仓储与内存实现（乐观锁、CAS 抢占）、`Start` / `Subscribe` 序号续读与心跳、`AsSubAgentTool`、Async / Sync 双模审批（`wait_for_approvals`、`PrincipalCodec`、改参复核、`BeforeResume`、TTL 过期）、事件统一投影到事件流 / `AuditLogger`（`Redactor` 脱敏）/ `Observer` |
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
