// budget_observe 演示运行治理：共享预算、错误熔断、可观测与中途停止。
//
// 要点：
//   - WithBudget 限制步数 / Token / 工具调用次数，防止模型陷入死循环烧钱；
//   - 同一工具以相同参数连续失败 3 次后自动熔断，不再真正执行；
//   - slogobs 输出结构化日志，默认只记元数据（工具名、字节数、Token），不记原文；
//   - 消费端随时 break，底层模型连接与工具协程都会被取消回收。
//
// 运行：go run ./examples/budget_observe
package main

import (
	"context"
	"errors"
	"fmt"
	"log"
	"log/slog"
	"os"
	"sync/atomic"

	agentkit "go.qbxhub.com/agentkit-go"
	"go.qbxhub.com/agentkit-go/adapter/slogobs"
	"go.qbxhub.com/agentkit-go/agenttest"
	"go.qbxhub.com/agentkit-go/domain/conversation"
	"go.qbxhub.com/agentkit-go/examples/internal/exampleutil"
)

type searchArgs struct {
	Keyword string `json:"keyword"`
}

func main() {
	ctx := context.Background()
	logger := slog.New(slog.NewTextHandler(os.Stdout, &slog.HandlerOptions{Level: slog.LevelInfo}))

	// ---------- 1. 错误熔断 ----------
	var invoked atomic.Int32
	flaky := agentkit.NewTool("search_inventory", "查询库存（演示：下游服务一直超时）",
		func(ctx context.Context, in searchArgs) (string, error) {
			invoked.Add(1)
			return "", errors.New("inventory service timeout")
		})

	var loop []agenttest.Reply
	for i := 0; i < 5; i++ { // 模型“固执地”用同样参数重试 5 次
		loop = append(loop, agenttest.ToolReply(agenttest.Call(fmt.Sprintf("c%d", i), "search_inventory", searchArgs{"羊毛衫"})))
	}
	loop = append(loop, agenttest.TextReply("库存服务暂时不可用，请稍后再试。"))

	ag, err := agentkit.New("inventory-bot",
		agentkit.WithLLM(exampleutil.LLM(loop...)),
		agentkit.WithTools(flaky),
		agentkit.WithObserver(slogobs.New(logger)), // 结构化观测日志
	)
	if err != nil {
		log.Fatal(err)
	}
	exampleutil.Title("1. 相同参数连续失败 → 自动熔断（下方含 slogobs 日志）")
	if _, err := exampleutil.PrintEvents(ag.RunStream(ctx, agentkit.RunRequest{Input: "羊毛衫还有货吗？"})); err != nil {
		log.Fatal(err)
	}
	fmt.Printf("模型请求调用 5 次，工具实际只执行了 %d 次\n", invoked.Load())

	// ---------- 2. 预算耗尽 ----------
	endless := make([]agenttest.Reply, 0, 10)
	for i := 0; i < 10; i++ {
		endless = append(endless, agenttest.Reply{
			ToolCalls: []conversation.ToolCall{agenttest.Call(fmt.Sprintf("s%d", i), "search_inventory", searchArgs{fmt.Sprintf("关键词%d", i)})},
			Usage:     conversation.Usage{PromptTokens: 800, CompletionTokens: 50},
		})
	}
	ag2, _ := agentkit.New("inventory-bot",
		agentkit.WithLLM(exampleutil.LLM(endless...)),
		agentkit.WithTools(flaky),
		agentkit.WithBudget(agentkit.Budget{MaxSteps: 20, MaxTokens: 3000}),
	)
	exampleutil.Title("2. Token 预算 3000 → 第 4 步超限，运行被终止")
	_, err = exampleutil.PrintEvents(ag2.RunStream(ctx, agentkit.RunRequest{Input: "把所有商品库存都查一遍"}))
	fmt.Printf("errors.Is(err, agentkit.ErrBudgetExceeded) = %v\n", errors.Is(err, agentkit.ErrBudgetExceeded))

	// ---------- 3. 消费端中途停止 ----------
	ag3, _ := agentkit.New("writer", agentkit.WithLLM(exampleutil.LLM(
		agenttest.TextReply("第一段：羊毛衫的保养要点。", "第二段：洗涤方式。", "第三段：晾晒与收纳。", "第四段：……"),
	)))
	exampleutil.Title("3. 只要第一段，拿到后立即 break")
	for ev, err := range ag3.RunStream(ctx, agentkit.RunRequest{Input: "写一篇羊毛衫保养指南"}) {
		if err != nil {
			log.Fatal(err)
		}
		if ev.Type == agentkit.EventTextDelta {
			fmt.Println("  收到：", ev.Delta)
			break // 剩余输出不再生成，模型连接与协程被释放
		}
	}
	fmt.Println("  已停止，后续段落不会再生成")
}
