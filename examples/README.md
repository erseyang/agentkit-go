# agentkit 示例

每个示例都是独立的 `main` 包。默认使用脚本化的 `agenttest.MockScriptedLLM`，**无需网络和密钥**即可运行，
便于直接观察框架行为。设置 `AGENTKIT_BASE_URL` 后切换为 OpenAI 兼容的真实模型：

```bash
# 本地 Ollama（无需密钥）
export AGENTKIT_BASE_URL=http://localhost:11434/v1
export AGENTKIT_MODEL=qwen2.5:3b
export AGENTKIT_NATIVE_JSON_SCHEMA=1   # 可选：Generate[T] 使用原生 json_schema

# 或云端服务
export AGENTKIT_BASE_URL=https://dashscope.aliyuncs.com/compatible-mode/v1
export AGENTKIT_API_KEY=...
export AGENTKIT_MODEL=qwen-plus
```

以上变量也可写进仓库根目录的 `.env`（模板见 [.env.example](../.env.example)），示例启动时会自动加载，无论从哪个目录 `go run`。
shell 中已 export 的变量优先，不会被 `.env` 覆盖。
接真实模型时脚本不再生效，输出由模型决定。

| 示例 | 场景 | 演示的能力 |
| :--- | :--- | :--- |
| [tool_calling](tool_calling/main.go) | 差旅助手：查两地天气 + 货币换算 | `NewTool` 泛型工具、Tag 推导 Schema、多步 ReAct、同一步多工具**并发**执行、`RunStream` 事件流 |
| [structured_output](structured_output/main.go) | 从客服对话抽取工单 | `Generate[T]`、`enum` / `desc` Tag、自定义 `JSONSchemaer`（高精度金额）、解析失败**自动重试** |
| [policy_guard](policy_guard/main.go) | 订单客服：查询与退款 | `PolicyEngine.CanUse` 按角色隐藏工具、`Evaluate` 按参数拒绝超额退款、`IdempotencyKey` 幂等、`Untrusted` 防间接注入 |
| [budget_observe](budget_observe/main.go) | 库存机器人与写作助手 | 相同参数连续失败**熔断**、Token **预算**耗尽终止、`slogobs` 脱敏日志、消费端 `break` 中途停止 |
| [multi_agent_approval](multi_agent_approval/main.go) | 门店补货：协调员 + 库存 / 采购子 Agent | `AsSubAgentTool` 主从委托、Sync 审批挂起与 `Resume`、Async 审批批准即执行、`Start` / `Subscribe` 序号续读、主管改参复核、`BeforeResume`、会话挂起时拒绝新请求 |
| [skills_context](skills_context/main.go) | 售后客服：退款 SOP 与多轮会话 | `embed.FS` 打包 `SKILL.md`、`load_skill` 按需读取、`WithRuntimeContext`、小窗口下的折叠与摘要压缩、会话摘要游标 |
| [speech_transcribe](speech_transcribe/main.go) | 会议转写：实时字幕 → 说话人对齐 → 纪要 | `transcribe.NewInput` 重采样分帧、转写会话断线续传、`AlignSpeakers`、`Generate[T]` 结构化纪要 |
| [rag_knowledge](rag_knowledge/main.go) | 售后客服：基于知识库回答并标注引用 | `Indexer` 切分入库、`knowledge_search` 工具模式与自动检索、按租户过滤、`knowledge_retrieved` 引用事件 |
| [chat_basic](chat_basic/main.go) | 基础对话 | 连接真实模型的最小示例（需配置上述环境变量） |

```bash
go run ./examples/tool_calling
go run ./examples/structured_output
go run ./examples/policy_guard
go run ./examples/budget_observe
go run ./examples/multi_agent_approval
go run ./examples/skills_context
go run ./examples/speech_transcribe
go run ./examples/rag_knowledge
```

`internal/exampleutil` 是示例共用的小工具：选择模型、打印事件流。
