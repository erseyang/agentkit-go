// rag_knowledge 演示检索增强（RAG）：售后客服基于知识库回答，并标注引用。
//
// 要点：
//   - Indexer 把文档按段落 / 句子切分、向量化后写入 VectorStore；
//     这里用内存存储，生产环境换成 contrib/pgvector 或 contrib/qdrant，代码不变；
//   - WithKnowledge 默认提供内置 knowledge_search 工具，由模型决定何时检索；
//     RetrieveAuto 则在每次运行开始时先检索，资料放进本轮用户消息（系统提示不变）；
//   - Filter 按发起人生成过滤条件：不同租户只能检索到自己的文档；
//   - 资料作为不可信数据交给模型，knowledge_retrieved 事件给出命中的文档，用于展示引用与审计。
//
// 默认使用离线的 HashEmbedder；设置 AGENTKIT_EMBED_MODEL（如 text-embedding-v4）后
// 使用 AGENTKIT_BASE_URL 上的 OpenAI 兼容 /embeddings 接口。
//
// 运行：go run ./examples/rag_knowledge
package main

import (
	"context"
	"embed"
	"fmt"
	"io/fs"
	"log"
	"os"
	"strings"

	agentkit "go.qbxhub.com/agentkit-go"
	"go.qbxhub.com/agentkit-go/adapter/openai"
	"go.qbxhub.com/agentkit-go/agenttest"
	"go.qbxhub.com/agentkit-go/examples/internal/exampleutil"
)

//go:embed kb/*.md
var kb embed.FS

func embedder() agentkit.Embedder {
	if model := os.Getenv("AGENTKIT_EMBED_MODEL"); model != "" && os.Getenv("AGENTKIT_BASE_URL") != "" {
		e, err := openai.NewEmbedder(openai.EmbedderConfig{BaseURL: os.Getenv("AGENTKIT_BASE_URL"), APIKey: os.Getenv("AGENTKIT_API_KEY"), Model: model})
		if err != nil {
			log.Fatal(err)
		}
		fmt.Println("[使用向量模型]", model)
		return e
	}
	fmt.Println("[使用离线 HashEmbedder，设置 AGENTKIT_EMBED_MODEL 可切换为真实向量模型]")
	return &agenttest.HashEmbedder{}
}

func main() {
	ctx := context.Background()
	emb := embedder()
	store := agentkit.NewMemoryVectorStore()

	exampleutil.Title("入库")
	var docs []agentkit.Document
	entries, _ := fs.ReadDir(kb, "kb")
	for _, e := range entries {
		b, _ := kb.ReadFile("kb/" + e.Name())
		text := string(b)
		title, _, _ := strings.Cut(strings.TrimPrefix(text, "# "), "\n")
		tenant := "retail"
		if e.Name() == "vip.md" {
			tenant = "enterprise" // 企业协议只对企业租户可见
		}
		docs = append(docs, agentkit.Document{ID: e.Name(), Title: title, Source: "kb/" + e.Name(), Text: text,
			Metadata: map[string]string{"tenant": tenant}})
	}
	ix := &agentkit.Indexer{Embedder: emb, Store: store, Splitter: agentkit.Splitter{Size: 120}}
	n, err := ix.Index(ctx, docs...)
	if err != nil {
		log.Fatal(err)
	}
	fmt.Printf("  %d 篇文档，%d 个片段\n", len(docs), n)

	retriever := &agentkit.VectorRetriever{Embedder: emb, Store: store}
	byTenant := func(_ context.Context, p agentkit.Principal) map[string]string {
		return map[string]string{"tenant": p.Tenant}
	}

	exampleutil.Title("工具模式：模型按需检索（零售租户）")
	llm := exampleutil.LLM(
		agenttest.ToolReply(agenttest.Call("c1", agentkit.KnowledgeToolName, `{"query":"签收超过七天还能退款吗"}`)),
		agenttest.TextReply("签收超过七天的退款需要提交主管审批，预计一个工作日内处理 [1]。如果已开发票，需要先红冲原发票 [1]。"),
	)
	agent, err := agentkit.New("support", agentkit.WithLLM(llm),
		agentkit.WithSystemPrompt("你是电商售后客服。只依据知识库回答，并用 [编号] 标注引用；知识库没有的内容如实说明。"),
		agentkit.WithKnowledge(agentkit.KnowledgeConfig{Retriever: retriever, TopK: 3, Filter: byTenant,
			Description: "检索售后知识库（退款、物流、发票、服务协议）。"}))
	if err != nil {
		log.Fatal(err)
	}
	req := agentkit.RunRequest{Input: "我签收八天了，还能退款吗？", Principal: agentkit.Principal{Subject: "c-1001", Tenant: "retail"}}
	if _, err := exampleutil.PrintEvents(agent.RunStream(ctx, req)); err != nil {
		log.Fatal(err)
	}

	exampleutil.Title("自动模式：运行开始先检索（企业租户）")
	llm = exampleutil.LLM(agenttest.TextReply("企业客户签收后三十天内都可以退款，由专属客户经理办理，无需主管审批 [1]。"))
	agent, err = agentkit.New("support", agentkit.WithLLM(llm),
		agentkit.WithSystemPrompt("你是电商售后客服。只依据资料回答，并用 [编号] 标注引用。"),
		agentkit.WithKnowledge(agentkit.KnowledgeConfig{Retriever: retriever, Mode: agentkit.RetrieveAuto, TopK: 2, Filter: byTenant}))
	if err != nil {
		log.Fatal(err)
	}
	req = agentkit.RunRequest{Input: "我们是企业客户，签收后多久内可以退款？", Principal: agentkit.Principal{Subject: "e-88", Tenant: "enterprise"}}
	if _, err := exampleutil.PrintEvents(agent.RunStream(ctx, req)); err != nil {
		log.Fatal(err)
	}
}
