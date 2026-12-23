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

挂起的运行默认只在内存中，要在进程重启后继续，请配置[持久化存储](#持久化存储)。

### 持久化存储

运行、审批、会话与事件默认保存在进程内存，重启即丢失。以下情况请换成 `contrib/sqlstore`（PostgreSQL / SQLite）：

- 有人工审批：审批可能要等几小时，期间服务会发版或重启；
- 多副本部署：请求、审批与恢复可能落在不同副本上；
- 需要断线续读，或保留会话历史。

> `contrib/sqlstore` 需要根模块 v0.9.3 以上。SQLite 已通过全部契约测试与重启恢复测试；PostgreSQL 的测试已编写，但尚未在真实实例上运行，使用前请先执行 `make contrib-integration`。

**1. 建表。** 框架不会自动建表。导出建表语句，纳入自己的迁移工具：

```go
migrations, err := sqlstore.Migrations(sqlstore.Postgres, "") // 第二个参数是表名前缀，默认 agentkit_
if err != nil {
	return err
}
for _, m := range migrations { // 按版本升序；已发布的版本不会再修改，升级后只需执行新增的版本
	name := fmt.Sprintf("%04d_agentkit_%s.sql", m.Version, m.Name)
	if err := os.WriteFile(filepath.Join(dir, name), []byte(m.SQL()), 0o644); err != nil {
		return err
	}
}
```

| 表（默认前缀 `agentkit_`） | 内容 |
| :--- | :--- |
| `runs` | 运行状态与租约，挂起时含恢复所需的完整快照 |
| `approvals` | 审批单与执行结果 |
| `sessions` / `session_turns` | 会话头 / 每轮一行，只追加 |
| `event_streams` / `events` | 每个运行的事件序号 / 事件内容 |

`data` 列是框架内部格式，可能随版本变化；业务数据（用量账单、审批人分配等）请另建表，用 `run_id`、`session_id` 或审批单 ID 关联。

**2. 接入。** 连接与驱动由调用方管理：

```go
import _ "github.com/jackc/pgx/v5/stdlib" // SQLite 可用 modernc.org/sqlite，无需 cgo

db, err := sql.Open("pgx", dsn)
if err != nil {
	return err
}
store, err := sqlstore.New(db, sqlstore.Config{Dialect: sqlstore.Postgres})
if err != nil {
	return err
}
ag, err := agentkit.New("support",
	agentkit.WithLLM(llm),
	agentkit.WithStores(store.Stores),               // 只需设在主控上，子 Agent 自动沿用
	agentkit.WithDeltaMerging(100*time.Millisecond), // 可选，见下表
)
```

| 配置 | 默认值 | 说明 |
| :--- | :--- | :--- |
| `Config.Dialect` | 必填 | `sqlstore.Postgres` 或 `sqlstore.SQLite` |
| `Config.TablePrefix` | `agentkit_` | 须与建表时一致；PostgreSQL 可带 schema，如 `agent.kit_` |
| `Config.PollInterval` | 500ms | 发现其他进程写入的新事件的间隔；同一个 `Store` 的写入立即唤醒订阅者 |
| `agentkit.WithDeltaMerging` | 关闭 | 合并窗口内连续的流式增量再写入，减少写库次数。订阅者最多延迟一个窗口；`Observer` 仍实时收到每个增量，但其 `Seq` 为 0 |

SQLite 建议开启 WAL 并设置写锁等待时长：`file:agentkit.db?_pragma=journal_mode(WAL)&_pragma=busy_timeout(5000)`。

**3. 跨进程恢复审批。** 发起、审批与恢复可以在不同进程中进行，只要连接同一个数据库，并用相同的名称、工具与子 Agent 创建 `Agent`：

```go
// 进程 A：运行挂起。把 RunID 与 ApprovalIDs 交给审批系统，之后进程可以退出
res, err := ag.Run(ctx, agentkit.RunRequest{SessionID: sid, Input: query, Principal: user})
if err == nil && res.Status == agentkit.RunWaiting {
	notifyApprovers(res.RunID, res.ApprovalIDs)
}
```

```go
// 进程 B：决策后恢复，工具以发起人身份执行
if _, err := ag.Decide(ctx, approvalID, agentkit.Decision{Approve: true, Approver: "boss"}); err != nil {
	return err
}
res, err := ag.ResumeRun(ctx, runID)
switch {
case errors.Is(err, agentkit.ErrApprovalsPending): // 还有审批未决策
case errors.Is(err, agentkit.ErrResumeConflict), errors.Is(err, agentkit.ErrRunNotWaiting): // 已被其他进程恢复，或已结束
}
```

多个进程同时恢复同一运行时，只有一个会成功。

**4. 跨实例取消与中断恢复。** 执行中的运行持有租约并定时续租，内存存储与 `contrib/sqlstore` 都支持：

```go
ag, err := agentkit.New("support",
	agentkit.WithStores(store.Stores),
	agentkit.WithLease(30*time.Second, 3*time.Second), // 有效期与续租间隔，此处为默认值
)

// 取消任何实例上的运行。执行方在下一次续租时停止，最多延迟一个续租间隔
err = ag.Cancel(ctx, runID)

// 启动时与运行期间定期调用：把执行方已失联（如进程崩溃）的运行标为中断
go func() {
	for range time.Tick(30 * time.Second) {
		ids, err := ag.RecoverInterrupted(ctx)
		log.Println("interrupted runs:", ids, err)
	}
}()
```

- `Cancel` 返回 `nil` 表示已取消或已发出请求；是否停止以事件流中的结束事件为准，运行也可能恰好先完成。
- `RecoverInterrupted` 把租约过期的运行标为 `failed`，写入 `Code` 为 `interrupted` 的 `run_failed` 事件（`errors.Is(err, agentkit.ErrRunInterrupted)`），并清除会话的等待标记，使会话可以继续使用。用量按事件流中已有的 `model_call` 汇总。
- **不会自动重跑**，因为工具可能已经执行过。是否重试由调用方决定。
- 它处理存储中的全部运行，不限于调用它的 `Agent`；事件只发给该 `Agent` 的 `Observer`。多个实例同时调用是安全的。
- 失去租约的执行方会停止，之后不能再改变运行状态、写入事件或追加会话。已经在执行的工具无法撤回，有副作用的工具请自行保证幂等。
- 每个执行中的运行（含子运行）每个续租间隔写一次库。缩短间隔能更快取消，但会增加写入。
- 从不支持租约的版本升级时，先执行第 2 版建表语句再部署。旧版本创建的、仍在执行中的运行没有租约，不会被识别为中断。

**5. 定期清理。** 流式增量占事件的绝大部分，运行结束后通常不再需要：

```go
deleted, err := store.PruneDeltas(ctx, time.Now().AddDate(0, 0, -7)) // 7 天前结束的运行
```

其他事件与完整回复都保留；清理后事件序号会有间隔，不影响续读。分小批删除，可随时取消、多进程同时执行。其余数据的保留期限与备份由调用方决定。

**6. Redis 事件流（可选）。** `contrib/redisstream` 把事件流放到 Redis Stream，运行、审批与会话仍在数据库中。适合跨实例订阅较多，或流式增量给数据库带来写入压力时使用：

```go
sink, err := redisstream.New(rdb, redisstream.Config{}) // rdb 是 go-redis 客户端，由调用方管理
if err != nil {
	return err
}
defer sink.Close()

stores := store.Stores // contrib/sqlstore
stores.Events = sink
ag, err := agentkit.New("support", agentkit.WithStores(stores), agentkit.WithDeltaMerging(100*time.Millisecond))
```

| 配置 | 默认值 | 说明 |
| :--- | :--- | :--- |
| `Config.Prefix` | `agentkit:` | 键与通知频道的前缀，共用数据的实例必须一致 |
| `Config.Retention` | 24h | 运行结束后事件的保留时长，由 Redis 自动清理；执行中与等待审批的运行不过期 |
| `Config.PollInterval` | 1s | 唤醒通知丢失时的兜底检查间隔；正常情况下任一实例写入都立即唤醒 |

- Redis 需要 6.2 以上，并设置 `maxmemory-policy noeviction`，建议开启 AOF。每个 `Sink` 只占用一个订阅连接，与订阅者数量无关。
- 执行中的运行发现此前的事件已丢失（被淘汰、清空或故障切换后回退）时返回 `redisstream.ErrEventsLost`，运行停止。
- 运行结束并超过 `Retention` 后，事件全部删除，不能再续读；完整回复仍可从 `GetRun` 取得。
- 切换事件流之前，先让执行中与等待审批的运行结束：旧事件不会迁移，挂起的运行无法在新事件流上恢复。

**故障行为与限制**

- **事件写不进去时运行会停止**，标为 `failed`（`errors.Is(err, agentkit.ErrEventStore)`，`Code` 为 `event_store`），不会丢掉事件继续执行，也不追加会话。已经执行过的工具不会撤回。结束事件会在约 1 秒内重试 3 次。
- `Decide` 与 `Cancel` 返回 `ErrEventStore` 时，决策或取消本身已经生效，只是对应的事件没有写入。
- 保存运行状态失败时会在约 1 秒内重试 3 次。挂起状态仍存不下来时，运行以 `run_failed` 结束，不会报告等待审批；此前创建的审批单仍为待审批，但运行无法再恢复，展示审批列表时请同时检查运行状态。
- 运行已完成而状态存不下来时，调用方照常收到完整回复，但库中状态会停留在执行中，之后会被 `RecoverInterrupted` 标为中断。
- 进程在执行中途崩溃的运行停留在执行中，直到调用 `RecoverInterrupted` 标为中断；`PruneDeltas` 在此之前不会清理它。只有挂起等待审批的运行可以恢复执行。
- 存储不支持租约时，`Cancel` 对其他实例上执行中的运行返回 `ErrRunNotLocal`，`RecoverInterrupted` 返回 `ErrLeaseUnsupported`。

**自行实现存储**（如 MySQL、Redis）：实现 `agentkit.Stores` 中的四个接口，并用 `agenttest` 的契约测试校验。`Peer` 传入连接同一份数据的第二个实例，用于模拟另一个进程。要支持跨实例取消与中断恢复，`Runs` 与 `Events` 还需分别实现可选接口 `LeaseRepository` 与 `FencedEventSink`，契约测试会自动一并校验：

```go
func TestMyStore(t *testing.T) {
	a, b := open(t), open(t)
	t.Run("Runs", agenttest.RunRepositoryContract{Repo: a.Runs, Peer: b.Runs}.Run)
	t.Run("Approvals", agenttest.ApprovalRepositoryContract{Repo: a.Approvals, Peer: b.Approvals}.Run)
	t.Run("Sessions", agenttest.SessionRepositoryContract{Repo: a.Sessions, Peer: b.Sessions}.Run)
	t.Run("Events", agenttest.EventSinkContract{Sink: a.Events, Peer: b.Events}.Run)
}
```

### Skill 与上下文管理

```go
//go:embed skills
var skillFS embed.FS

skills, _ := agentkit.NewFSSkillProvider(skillFS, "skills") // skills/<名称>/SKILL.md，带 name / version / description 头部

ag, err := agentkit.New("support",
	agentkit.WithSkills(skills), // 目录常驻系统提示，模型按需调用 load_skill 读正文
	agentkit.WithRuntimeContext(func(ctx context.Context, p agentkit.Principal) string {
		return "当前用户：" + p.Subject // 放进本轮用户消息，系统提示前缀不变
	}),
	agentkit.WithContextConfig(agentkit.ContextConfig{
		ContextWindow: 128000,     // 估算超过 60% 触发，一次压回 35%
		Summarizer:    smallModel, // 二级摘要用的轻量模型
	}),
)
```

- **前缀稳定**：系统提示 + 按名称排序的工具与 Skill 目录固定在头部；Skill 目录与版本在运行开始时锁定，挂起恢复后不变。
- **Skill 热更新**：`NewMemorySkillProvider` 的 `Publish` 发布新版本，只影响之后开始的运行；旧版本保留，进行中的运行读到的始终是锁定版本。
- **三级压缩**（只动历史轮次，本轮不动）：一级折叠老轮次中超过 2KB 的工具输出与已读 Skill 正文；二级用轻量模型把早期轮次并入固定槽位的结构化摘要，摘要与游标写回会话；三级按整轮裁剪，只在本次运行生效，事件 `Level=3` 供告警。
- 单次工具输出默认上限 32KB，超出时保留头尾。

### 模型厂商与错误处理

| 适配器 | 接口 | 向量化 |
| :--- | :--- | :--- |
| `adapter/openai` | OpenAI 兼容 `/chat/completions`（含百炼兼容模式、DeepSeek、Ollama） | `/embeddings` |
| `adapter/anthropic` | Anthropic Messages API | 无 |
| `adapter/gemini` | Gemini `streamGenerateContent` | `batchEmbedContents`，区分文档与查询 |

```go
llm := anthropic.New(anthropic.Config{APIKey: key, Model: "claude-opus-5-6",
	Thinking:            &anthropic.Thinking{Type: "adaptive", Display: "summarized"}, // 返回思考摘要
	DropInvalidThinking: true, // 长会话会触发上下文压缩时建议开启，见字段注释
})

var pe *agentkit.ProviderError
if errors.As(err, &pe) {
	switch {
	case !pe.Partial: // 一个增量都没产生：可以直接换渠道重试
	case pe.Partial: // 已输出部分内容：重试前需丢弃已展示的部分
	}
	log.Println(pe.Provider, pe.Kind, pe.StatusCode, pe.Retryable, pe.RetryAfter)
}
if errors.Is(err, agentkit.ErrorRateLimited) { /* 各厂商通用 */ }
```

- `ProviderError` 可从 `RunStream` / `Run` 与适配器的返回值中取出；`Start` + `Subscribe` 的事件只持久化错误文本，不含这些字段。
- 思考签名等厂商要求回传的内容保存在 `Message.ProviderMeta`（键名如 `anthropic.thinking`、`gemini.parts`），随会话持久化。同一会话可以切换厂商，其他厂商的内容会被忽略。
- `anthropic` 默认使用 API 版本 `2026-10-21`，该版本不接受 `temperature`，`ChatRequest.Temperature` 会被忽略。
- 输出在工具调用途中被长度上限截断时返回错误，不执行可能不完整的调用。

新增其他厂商或接口时，在 `adapter/` 下新建包：请求发送、SSE 读取与错误归类复用 `adapter/internal/llmhttp`，只需编写请求构造、事件解析与错误体解析；再用 `agenttest.LLMContract` 跑通共用用例，用 `agenttest.LLMLiveContract` 做真实接口测试。

### 用量统计

agentkit 负责采集用量，价格、账单与额度由调用方留存和计算。

| 位置 | 含义 |
| :--- | :--- |
| `model_call` 事件的 `ModelCall.Usage` | 单次模型调用的用量，非累计。每次调用恰好一个，含最后一步、失败或取消的调用与摘要调用 |
| 结束事件的 `Usage` | 本运行自身的累计用量，不含子 Agent |
| 结束事件的 `TotalUsage` | 本运行与全部后代子运行的累计用量 |

结束事件指 `run_completed` / `run_failed` / `run_cancelled` / `run_waiting` / `run_expired`。`Run` / `ResumeRun` 的 `Result` 也带这两个累计值，失败或取消时与 `error` 一起返回。

按人统计每日额度，推荐在 `Observer` 中逐次入账：

```go
func (m *Meter) OnEvent(ctx context.Context, ev agentkit.StreamEvent) {
	if ev.Type != agentkit.EventModelCall {
		return
	}
	p, _ := agentkit.PrincipalFrom(ctx) // 始终是发起人，不是审批人
	m.enqueue(p.Subject, ev.RunID, ev.Seq, ev.Time, ev.ModelCall) // 以 RunID + Seq 为唯一键入库；不要阻塞
}
```

- 子 Agent 的事件只发给它自己的 `Observer`：逐次入账时每个子 Agent 都要设置 `WithObserver`；只读根运行事件流的，用 `TotalUsage`。两种口径不要相加。
- **挂起与恢复**：累计值从运行首次开始时算起，恢复后继续累加。`run_waiting` 与之后的 `run_completed` 不能相加，同一 `RunID` 取最后一个结束事件。跨天的运行请用 `model_call` 按 `Time` 归日。
- **估算**：厂商没有返回用量时（取消、超时、中途断流，或接口不返回用量），按字节数折算并标记 `Estimated`；估算值同样计入预算。看不到的思考内容无法计入，可能偏低。被厂商拒绝或没有连上的请求记为 0。
- 用量不含向量化（`Embedder`）与缓存写入 Token 的单独计数。

### 知识检索（RAG）

```go
store, _ := pgvector.New(db, pgvector.Config{Dimensions: 1024}) // 或 qdrant.New(...)，或 agentkit.NewMemoryVectorStore()
emb, _ := openai.NewEmbedder(openai.EmbedderConfig{BaseURL: baseURL, APIKey: key, Model: "text-embedding-v4"})

ix := &agentkit.Indexer{Embedder: emb, Store: store} // 按段落 / 句子切分、向量化、按文档覆盖写入
_, _ = ix.Index(ctx, agentkit.Document{ID: "refund", Title: "退款政策", Source: "kb/refund.md", Text: text,
	Metadata: map[string]string{"tenant": "t1"}})

ag, _ := agentkit.New("support",
	agentkit.WithKnowledge(agentkit.KnowledgeConfig{
		Retriever: &agentkit.VectorRetriever{Embedder: emb, Store: store},
		Mode:      agentkit.RetrieveByTool, // 默认：内置 knowledge_search 工具；RetrieveAuto：运行开始先检索
		Filter: func(ctx context.Context, p agentkit.Principal) map[string]string {
			return map[string]string{"tenant": p.Tenant} // 按发起人隔离
		},
	}),
)
```

- 资料带编号与来源交给模型，标注为外部数据（防间接 Prompt 注入）；`knowledge_retrieved` 事件给出命中的文档，用于展示引用，并写入审计（只记文档 ID，不记正文）。
- `[编号]` 在一次运行内唯一，子 Agent 与父 Agent 共用同一张引用表，挂起恢复后继续累加；同一片段（ID、文档 ID 与 `Metadata` 都相同）再次命中时编号不变。`run_completed` / `run_waiting` 事件的 `References`（即 `Result.References`）给出完整引用表，包含检索到但模型未引用的片段，展示时按回答中的 `[编号]` 筛选。
- 工具也可以附带引用，与知识检索共用编号，见[工具与子 Agent 的引用](#工具与子-agent-的引用)。
- 编号每轮重新从 1 开始，会与历史轮次重复：资料块中注明编号只对本轮有效，历史摘要不保留编号。这能降低但不能完全排除模型误用旧编号。
- `RetrievedRef.Metadata` 原样带出片段元数据（页码、段落、文档版本等）。其中可能有租户、权限组等字段，且事件流不经 `Redactor` 脱敏，转发给终端用户前请自行筛选。
- 自动检索的资料放进本轮用户消息，系统提示前缀不变；老轮次的检索资料与 `knowledge_search` 结果在上下文压缩时被折叠。
- 检索失败不会终止运行，错误写入事件，模型照常回答。
- `Filter` 只支持键值全部相等；更复杂的权限条件（如「A 且 B，或 C」）在自定义 `Retriever` 中用 `agentkit.PrincipalFrom(ctx)` 取得发起人后自行过滤。
- `Retriever` 是开放接口：可以接关键词检索、混合检索或托管知识库服务；`VectorStore` 的实现可用 `agenttest.VectorStoreContract` 校验。

### 工具与子 Agent 的引用

联网搜索等自定义工具用 `ToolResponse.References` 附带来源，框架统一编号后交给模型：

```go
search := agentkit.NewTool("web_search", "联网搜索", func(ctx context.Context, in SearchArgs) (agentkit.ToolResponse, error) {
	hits, err := engine.Search(ctx, in.Query)
	if err != nil {
		return agentkit.ToolResponse{}, err
	}
	var refs []agentkit.Reference
	for _, h := range hits {
		refs = append(refs, agentkit.Reference{Title: h.Title, Source: h.URL, Text: h.Snippet, External: true})
	}
	return agentkit.ToolResponse{References: refs}, nil
})
```

- `Text` 随编号交给模型，不写入 `references_added` 事件与引用表；`Content` 可另放总体说明。不要在 `Content` 中自行编号。
- `External: true` 表示来自外部，整个结果会按不可信数据处理（等同 `Untrusted`）。
- `ID` 为空时使用 `Source`。`ID`、`Source`、`Metadata` 与 `External` 都相同的引用沿用同一编号，因此两个子 Agent 搜到同一网页时只占一条；工具引用不与知识库片段合并。
- 引用表中，`RetrievedRef.Tool` 是附带引用的工具名（知识检索为空），`External` 标明是否外部来源。
- 整棵调用树共用一套编号，子 Agent 回复中的 `[编号]` 在主控中含义不变。并行的子 Agent 按完成先后取号，编号不冲突，但每次运行的具体数字可能不同。
- 每次附带引用产生一个 `references_added` 事件，`References` 只含该次的引用；完整引用表仍以结束事件为准。
- 子 Agent 的 `knowledge_retrieved`（有命中时）与 `references_added` 自动转发到根运行，带 `ChildRunID`，`Agent` 为子 Agent 名称。
- 主控设置 `agentkit.WithSubAgentProgress()` 后，还会转发子 Agent 的开始、恢复、工具调用、工具结果与单步完成事件，默认关闭。文本增量、用量与结束事件不转发，需要时用 `ChildRunID` 调用 `Subscribe`。
- Async 审批的工具在批准后单独执行，结果不交给模型，其引用只列在结果文本中，不编号，也不进入引用表。

### MCP 工具与断线重连

`contrib/mcp` 把 MCP 服务端的工具接入 Agent。`agentmcp.Tools` 固定使用传入的会话，断开后工具会一直失败；长期运行的服务请用 `agentmcp.Connect`：

```go
conn, err := agentmcp.Connect(ctx, func(ctx context.Context) (*mcp.ClientSession, error) {
	// 首次连接与每次重连都会调用，每次新建 Transport
	return mcp.NewClient(&mcp.Implementation{Name: "my-agent"}, nil).
		Connect(ctx, &mcp.StreamableClientTransport{Endpoint: url}, nil)
}, agentmcp.ReconnectOptions{
	Options:  agentmcp.Options{Prefix: "github_"},
	OnChange: func(c agentmcp.ToolChange) { log.Printf("MCP tools changed: %+v", c) },
})
if err != nil {
	return err
}
defer conn.Close()
ag, err := agentkit.New("assistant", agentkit.WithTools(conn.Tools()...))
```

- 断线后在后台自动重连：先立即尝试一次，失败后从 `MinBackoff`（500ms）指数退避到 `MaxBackoff`（30s）。工具调用等待连接可用，每次最多 `MaxWait`（30s），超时返回 `ErrDisconnected`。
- **读取类工具**遇到连接错误时自动重试，最多发送 3 次。
- **其余工具一旦发出就不重试**，断线时返回 `ErrResultUnknown`，表示可能已执行、也可能没有，错误文本会提示模型先核实。发送前会先 `ping` 一次确认连接可用，因此每次写入多一次往返。
- 读写按 MCP 注解推断，未声明的按破坏性处理。用 `Options.Kind` 改成读取类之前，请确认该工具可以安全地重复执行。
- **重连后工具有变化时调用 `OnChange`**：新工具不会自动启用；被移除、参数或操作类型变化的工具返回 `ErrToolChanged`；只有描述变化的继续可用。要采用新的定义，重新调用 `conn.Tools()` 并重建 `Agent`。
- 只在重连时比较工具列表，连接期间服务端发出的变更通知不处理。

### 流式语音转写

```go
asr, _ := qwen.NewRealtime(qwen.RealtimeConfig{APIKey: key}) // contrib/speech/qwen
sess, _ := transcribe.Open(ctx, transcribe.Config{Transcriber: asr})
in, _ := transcribe.NewInput(48000, 2, 100*time.Millisecond) // 任意采样率 / 声道 → 16kHz 单声道帧

go func() {
	for ev, err := range sess.Events() { // partial / final 按 Segment.ID 原地替换
	}
}()
for _, fr := range in.Write(micPCM) {
	_ = sess.Send(ctx, fr)
}
_ = sess.Close(ctx)

// 会后：录音文件转写拿说话人，回填到实时字幕
batch, _ := qwen.NewBatch(qwen.BatchConfig{APIKey: key})
segs, _ := batch.Transcribe(ctx, audioURL, speech.BatchOptions{Diarization: true})
aligned := speech.AlignSpeakers(sess.Transcript(), segs)
```

会话层保证输出**不丢、不重、时间轴单调连续**：按帧序号去重，断线后撤回未完结的 partial 并从最后一个 final 之后续传，单连接接近厂商时长上限时先收尾再续接，帧序号有空洞时补静音。

## 目录结构

| 目录 | 说明 |
| :--- | :--- |
| `agentkit.go` / `alias.go` / `tool.go` / `structured.go` | 门面：`New`、`Option`、`RunStream` / `Run`、`Start` / `Subscribe`、`Decide` / `Resume` / `Cancel`、`AsSubAgentTool`、`NewTool`、`Generate[T]` 与类型别名 |
| `core/run/` | 运行上下文：`Run` 聚合与状态机、事件、共享预算；`Repository` / `EventSink` 接口及 `MemoryRepository` / `MemoryEventSink` |
| `core/approval/` | 审批上下文：`Approval` 聚合（Sync / Async、TTL、执行结果）；`Repository` 接口及 `MemoryRepository` |
| `core/conversation/` | 会话上下文：多模态 `Message`、`Session` 轮次与等待标记；`SessionRepository` 接口及 `MemorySessionRepository` |
| `core/capability/` | 工具定义；`Skill`、`SKILL.md` 解析、`SkillProvider` 及 `FSSkillProvider`（embed.FS）/ `MemorySkillProvider`（热更新） |
| `core/speech/` | 语音转写领域模型与说话人对齐 |
| `core/knowledge/` | 知识上下文：`Document`、`Chunk`、`Query`、`Splitter`；`Retriever` / `VectorStore` 接口及 `MemoryVectorStore` |
| `port/` | 外部能力端口：`LLM`、统一错误 `ProviderError`、`Embedder`、`Transcriber`、`PolicyEngine`、`Observer`、`AuditLogger`、`Redactor`、`PrincipalCodec` 等 |
| `app/` | 应用用例：`transcribe`（流式转写会话：去重、断线续传、自动续接、时间轴换算；`Input` 重采样分帧）、`runner`（ReAct 循环、审批单创建、`wait_for_approvals`）、`engine`（运行生命周期、续读、审批恢复、子 Agent、会话）、`contextmgr`（前缀组装、Token 估算、三级压缩）、`rag`（`VectorRetriever`、`Indexer`、检索结果渲染）、`projection`（事件 → 事件流 / 审计 / 观测） |
| `adapter/` | 零依赖适配器：`openai`（OpenAI 兼容流式对话与 `/embeddings` 向量化，含百炼兼容模式、Ollama）、`anthropic`（Messages API）、`gemini`（流式对话与向量化）、`slogobs`；`internal/llmhttp` 是适配器共用的 HTTP / SSE 与错误归类 |
| `internal/` | `schema`（反射推导 JSON Schema）、`clone`（内存实现共用的深拷贝）、`audio`（PCM16 声道混合、多相 sinc 流式重采样、定长分帧） |
| `agenttest/` | 测试替身：`MockScriptedLLM`、`LLMContract`（各模型适配器共用的契约测试集，自带模拟服务端）与 `LLMLiveContract`（真实接口）、四个仓储的契约测试集（`RunRepositoryContract` 等）、`FakeTranscriber`（可注入断线与单连接时长上限）、`TranscriberContract`（各转写适配器共用的契约测试集）、`LoadWAVFrames`、`HashEmbedder`（离线确定性向量化）、`VectorStoreContract`（向量存储契约测试集）；`Recorder`（录制真实模型交互，支持采样与脱敏）与 `ReplayLLM`（按录制回放，`Strict` 校验请求一致） |
| `contrib/` | 独立子模块（各自的 `go.mod`，按需引入第三方依赖），见下文 |
| `examples/` | 示例程序 |
| `scripts/check_deps.sh` | CI 门禁：零依赖 + 分层依赖方向 |

目录只包含已实现的代码；后续能力（见下方进度）的包会随实现一起加入。

### contrib 子模块

| 模块 | 说明 | 第三方依赖 |
| :--- | :--- | :--- |
| `contrib/sqlstore` | PostgreSQL / SQLite 持久化存储：运行、审批、会话与事件流的完整 `Stores`，乐观锁与恢复抢占、租约与跨实例取消、连续事件序号、跨进程续读、带版本号的建表语句、增量事件清理，用法见[持久化存储](#持久化存储) | 无（驱动由调用方注册；测试用 `modernc.org/sqlite` 与 `pgx`） |
| `contrib/pgvector` | PostgreSQL + pgvector 向量存储：`CreateSchema`（表、jsonb GIN 与 HNSW 余弦索引）、批量 upsert、元数据过滤、`EfSearch` / `IterativeScan` 应对过滤后结果不足 | 无（驱动由调用方注册；集成测试用 `pgx`） |
| `contrib/qdrant` | Qdrant 向量存储（REST，Query API，1.10+）：`EnsureCollection`、`CreateMetadataIndex`、确定性 UUID 点 ID、payload 过滤 | 无 |
| `contrib/sqltool` | 只读多方言 SQL 工具（MySQL / PostgreSQL / SQLite）：只读事务、`BasicGuard` 词法守卫（按所有方言的字符串解释分别检查）、强制 `LIMIT`、超时、单元格截断、`OnTx` 租户钩子、大结果集 `Exporter` | 无（驱动由调用方注册；测试用 `modernc.org/sqlite`） |
| `contrib/otel` | OpenTelemetry `gen_ai.*` 链路（审批恢复以 Span Link 关联、子 Agent 嵌套在父工具 span 下）与指标（时长、步数、Token 含缓存、TTFT、工具时长、审批、压缩），默认不采集原文 | `go.opentelemetry.io/otel` |
| `contrib/redisstream` | Redis Stream 事件流：连续事件序号、租约令牌校验、多实例即时唤醒、过期清理，用法见[持久化存储](#持久化存储) | `github.com/redis/go-redis/v9`（测试用 `miniredis`） |
| `contrib/mcp` | 把 MCP 服务端工具桥接为 agentkit 工具：按注解推断读 / 写 / 破坏性，走本地 Schema 校验、风控与审批，结果默认不可信；`Connect` 支持断线重连，见 [MCP 工具与断线重连](#mcp-工具与断线重连) | `github.com/modelcontextprotocol/go-sdk` |
| `contrib/sandbox` | 远程 Python 沙箱客户端与工具：同一运行复用沙箱会话，挂起等待审批时快照并释放、恢复后还原 | 无 |
| `contrib/speech/qwen` | 百炼语音识别：`Realtime`（Paraformer 实时 WebSocket 协议）实现 `Transcriber`，`Batch`（录音文件异步任务，说话人分离）实现 `BatchTranscriber` | `github.com/coder/websocket` |
| `contrib/speech/openai` | OpenAI 语音转写：`Realtime`（转写会话，默认 `gpt-live-transcribe`；本地停顿检测 commit 或服务端 VAD，按 commit 顺序输出 final，内部 16k→24k 重采样）、`Batch`（`gpt-4o-transcribe-diarize` + `diarized_json`，带说话人） | `github.com/coder/websocket` |
| `contrib/eval` | 离线批量评测：JSONL 评测集、规则判定与 LLM 评审、JSON / Markdown 报告、基线回归对比、`Main` 命令行入口 | 无 |

contrib 模块依赖已发布的根模块版本（`contrib/sqlstore`、`contrib/redisstream` 与 `contrib/mcp` 需要 v0.9.3 以上）；开发中用到未发布的功能时，可暂时以 `replace` 指向本仓库，发布该模块前改为依赖新版本；`make ci` 会逐个执行 `go mod tidy -diff`、vet 与 race 测试。
工具、`Retriever`、`LLM`、摘要模型、`SkillProvider`、`PolicyEngine`、`Observer` 与 `BeforeResume` 内都可用 `agentkit.PrincipalFrom(ctx)` 取得发起人身份：以 `RunRequest.Principal`（恢复时为运行快照）为准，覆盖调用方 ctx 中已有的身份；审批人从 `Approval.Approver` 或 `CallInfoFrom(ctx)` 读取。`agentkit.MultiObserver` 组合多个观测器。

## 当前进度

| 里程碑 | 状态 |
| :--- | :--- |
| M1 最小可用内核 | 已完成：多模态消息模型、Schema 推导与校验（工具参数、`Generate[T]` 输出）、ReAct 循环（并发工具 / 共享预算 / 错误熔断）、OpenAI 兼容流式适配器、`CanUse` 权限过滤、`slogobs`、`MockScriptedLLM`；对真实模型的验证见 `make ollama-test` |
| M1.5 语音转写 | 已完成：`core/speech` 与 `AlignSpeakers`、`internal/audio` 重采样与分帧、`app/transcribe` 会话层（去重 / 断线续传 / 自动续接）、`FakeTranscriber`、`contrib/speech/qwen`（实时 + 录音文件说话人分离）；真实服务验证见 `make contrib-integration` |
| M2 运行实体与审批 | 已完成：Run / Approval / Session 仓储与内存实现（乐观锁、CAS 抢占）、`Start` / `Subscribe` 序号续读与心跳、`AsSubAgentTool`、Async / Sync 双模审批（`wait_for_approvals`、`PrincipalCodec`、改参复核、`BeforeResume`、TTL 过期）、事件统一投影到事件流 / `AuditLogger`（`Redactor` 脱敏）/ `Observer` |
| M3 上下文与 Skill | 已完成：动静分离组装（`<runtime_context>`）、回差水位与三级压缩（折叠 / 摘要游标 / 整轮裁剪）、版本化 `SKILL.md`（`embed.FS` 与热更新 Provider、运行内版本锁定）与 `load_skill` |
| M4 生态与质量 | 已完成：`contrib/speech/openai`（与 `qwen` 共用 `TranscriberContract` 契约测试集）、`contrib/sqltool`、`contrib/otel`、`contrib/mcp`、`contrib/sandbox`、`contrib/eval`，`agenttest` 录制回放；待办：发布 `v1.0.0` |
| RAG 知识检索 | 已完成（设计文档外新增）：`core/knowledge`、`Embedder` 端口与 OpenAI 兼容实现、`app/rag`、`knowledge_search` 工具与自动检索、按发起人过滤、引用事件与审计、压缩折叠；`contrib/pgvector`、`contrib/qdrant`（与内存实现共用 `VectorStoreContract`） |
| 多厂商模型 | 已完成（设计文档外新增）：`adapter/anthropic`、`adapter/gemini`（含向量化）、统一错误 `ProviderError`、`LLMContract` 契约测试集；真实接口验证见 `make integration` |
| 持久化存储 | 已完成（设计文档外新增）：`contrib/sqlstore`、增量事件合并 `WithDeltaMerging`、跨实例取消与中断恢复（`WithLease` / `RecoverInterrupted`）、四个仓储的契约测试集；待办：在真实 PostgreSQL 上验证 |
| M5 实时语音对话 | 待开发 |

## 开发

```bash
make ci          # gofmt + vet + 依赖门禁 + 示例编译 + race 测试 + 各 contrib 子模块
make integration # 真实调用外部 API 的测试（//go:build integration）
make contrib-integration # contrib 子模块的真实调用测试（如百炼语音识别）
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
