// chat_basic 演示基础流式对话、泛型工具与结构化输出。
//
// 运行（变量也可写进仓库根目录的 .env，启动时自动加载）：
//
//	export AGENTKIT_BASE_URL=https://dashscope.aliyuncs.com/compatible-mode/v1
//	export AGENTKIT_API_KEY=...
//	export AGENTKIT_MODEL=qwen-plus
//	go run ./examples/chat_basic
package main

import (
	"context"
	"fmt"
	"log"
	"log/slog"
	"os"
	"time"

	agentkit "go.qbxhub.com/agentkit-go"
	"go.qbxhub.com/agentkit-go/adapter/openai"
	"go.qbxhub.com/agentkit-go/adapter/slogobs"
	_ "go.qbxhub.com/agentkit-go/examples/internal/exampleutil" // 自动加载根目录 .env
)

type timeArgs struct {
	Timezone string `json:"timezone" desc:"IANA 时区，如 Asia/Shanghai"`
}

type summary struct {
	Title    string   `json:"title" desc:"一句话标题"`
	Keywords []string `json:"keywords"`
}

func main() {
	ctx := context.Background()

	nowTool := agentkit.NewTool("current_time", "查询指定时区的当前时间",
		func(ctx context.Context, in timeArgs) (string, error) {
			loc, err := time.LoadLocation(in.Timezone)
			if err != nil {
				return "", err
			}
			return time.Now().In(loc).Format(time.RFC3339), nil
		})

	ag, err := agentkit.New("assistant",
		agentkit.WithLLM(openai.New(openai.Config{
			BaseURL: os.Getenv("AGENTKIT_BASE_URL"),
			APIKey:  os.Getenv("AGENTKIT_API_KEY"),
			Model:   os.Getenv("AGENTKIT_MODEL"),
		})),
		agentkit.WithSystemPrompt("你是一个简洁的中文助手。"),
		agentkit.WithTools(nowTool),
		agentkit.WithBudget(agentkit.Budget{MaxSteps: 8, MaxTokens: 32000}),
		agentkit.WithObserver(slogobs.New(slog.Default())),
	)
	if err != nil {
		log.Fatal(err)
	}

	for ev, err := range ag.RunStream(ctx, agentkit.RunRequest{Input: "上海现在几点？"}) {
		if err != nil {
			log.Fatal(err)
		}
		if ev.Type == agentkit.EventTextDelta {
			fmt.Print(ev.Delta)
		}
	}
	fmt.Println()

	out, err := agentkit.Generate[summary](ctx, ag, agentkit.RunRequest{Input: "总结：Go 1.23 引入了 range-over-func 迭代器。"})
	if err != nil {
		log.Fatal(err)
	}
	fmt.Printf("%+v\n", out)
}
