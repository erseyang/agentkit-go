// tool_calling 演示多步 ReAct 与并发工具调用：一个“差旅助手”。
//
// 要点：
//   - agentkit.NewTool 用强类型函数定义工具，参数 Schema 由结构体 Tag 自动推导；
//   - 模型在同一步发起多个工具调用时，框架并发执行并按调用顺序回注结果；
//   - RunStream 以 iter.Seq2 推送事件，可边执行边展示。
//
// 运行：go run ./examples/tool_calling
package main

import (
	"context"
	"fmt"
	"log"
	"time"

	agentkit "go.qbxhub.com/agentkit-go"
	"go.qbxhub.com/agentkit-go/agenttest"
	"go.qbxhub.com/agentkit-go/domain/conversation"
	"go.qbxhub.com/agentkit-go/examples/internal/exampleutil"
)

type weatherArgs struct {
	City string `json:"city" desc:"城市名，如 上海"`
}

type weather struct {
	City      string `json:"city"`
	Condition string `json:"condition"`
	TempC     int    `json:"temp_c"`
}

type currencyArgs struct {
	Amount float64 `json:"amount" desc:"金额"`
	From   string  `json:"from" enum:"CNY,USD,JPY"`
	To     string  `json:"to" enum:"CNY,USD,JPY"`
}

// 演示用的静态数据，真实场景应调用业务服务。
var weatherDB = map[string]weather{
	"上海": {"上海", "小雨", 12},
	"东京": {"东京", "晴", 9},
}

var rates = map[string]float64{"CNY": 1, "USD": 7.2, "JPY": 0.048} // 1 单位折合人民币

func main() {
	getWeather := agentkit.NewTool("get_weather", "查询城市当前天气",
		func(ctx context.Context, in weatherArgs) (weather, error) {
			time.Sleep(300 * time.Millisecond) // 模拟慢接口，便于观察并发
			w, ok := weatherDB[in.City]
			if !ok {
				return weather{}, fmt.Errorf("暂无 %s 的天气数据", in.City)
			}
			return w, nil
		})

	convert := agentkit.NewTool("convert_currency", "货币换算",
		func(ctx context.Context, in currencyArgs) (map[string]any, error) {
			from, ok1 := rates[in.From]
			to, ok2 := rates[in.To]
			if !ok1 || !ok2 {
				return nil, fmt.Errorf("不支持的币种 %s/%s", in.From, in.To)
			}
			return map[string]any{"amount": in.Amount * from / to, "currency": in.To}, nil
		})

	// 脚本：第 1 步并发查两地天气 → 第 2 步换算预算 → 第 3 步给出结论。
	llm := exampleutil.LLM(
		agenttest.Reply{
			ToolCalls: []conversation.ToolCall{
				agenttest.Call("call_1", "get_weather", weatherArgs{"上海"}),
				agenttest.Call("call_2", "get_weather", weatherArgs{"东京"}),
			},
			Usage: conversation.Usage{PromptTokens: 320, CompletionTokens: 40},
		},
		agenttest.Reply{
			ToolCalls: []conversation.ToolCall{agenttest.Call("call_3", "convert_currency", currencyArgs{5000, "CNY", "JPY"})},
			Usage:     conversation.Usage{PromptTokens: 420, CompletionTokens: 30},
		},
		agenttest.Reply{
			Text:  []string{"上海今天小雨 12°C，东京晴 9°C，", "建议带伞和外套。", "5000 元约合 104167 日元。"},
			Usage: conversation.Usage{PromptTokens: 500, CompletionTokens: 60},
		},
	)

	ag, err := agentkit.New("travel-assistant",
		agentkit.WithLLM(llm),
		agentkit.WithSystemPrompt("你是差旅助手。需要实时信息时调用工具，回答简洁。"),
		agentkit.WithTools(getWeather, convert),
		agentkit.WithBudget(agentkit.Budget{MaxSteps: 6}),
	)
	if err != nil {
		log.Fatal(err)
	}

	exampleutil.Title("差旅助手：上海飞东京")
	start := time.Now()
	_, err = exampleutil.PrintEvents(ag.RunStream(context.Background(), agentkit.RunRequest{
		Input: "我明天从上海去东京出差，两地天气怎么样？预算 5000 人民币大概是多少日元？",
	}))
	if err != nil {
		log.Fatal(err)
	}
	// 两次 get_weather 各 300ms，并发执行时总耗时约 300ms 而不是 600ms。
	fmt.Printf("\n总耗时 %v（两个天气查询并发执行）\n", time.Since(start).Round(10*time.Millisecond))
}
