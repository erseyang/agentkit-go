// structured_output 演示 agentkit.Generate[T]：从客服对话中抽取强类型工单。
//
// 要点：
//   - 目标结构体的 json / desc / enum Tag 自动转成 JSON Schema；
//   - 自定义类型实现 JSONSchema() 即可控制自己的 Schema（这里是高精度金额 Decimal）；
//   - 模型支持原生 json_schema 时直接约束输出；否则降级为提示词约束，
//     解析失败会把错误反馈给模型自动重试（本示例脚本第一次故意输出非法内容）。
//
// 运行：go run ./examples/structured_output
package main

import (
	"context"
	"encoding/json"
	"fmt"
	"log"
	"regexp"

	agentkit "go.qbxhub.com/agentkit-go"
	"go.qbxhub.com/agentkit-go/agenttest"
	"go.qbxhub.com/agentkit-go/examples/internal/exampleutil"
)

// Decimal 是以字符串保存的高精度金额，避免 float 误差。
type Decimal string

var decimalRe = regexp.MustCompile(`^-?\d+(\.\d{1,2})?$`)

// JSONSchema 实现 agentkit.JSONSchemaer。
func (Decimal) JSONSchema() map[string]any {
	return map[string]any{"type": "string", "pattern": decimalRe.String(), "description": "金额，最多两位小数"}
}

// UnmarshalJSON 同时接受 "12.50" 与 12.5 两种写法并校验格式。
func (d *Decimal) UnmarshalJSON(b []byte) error {
	var s string
	if err := json.Unmarshal(b, &s); err != nil {
		var n json.Number
		if err := json.Unmarshal(b, &n); err != nil {
			return fmt.Errorf("decimal: %s", b)
		}
		s = n.String()
	}
	if !decimalRe.MatchString(s) {
		return fmt.Errorf("decimal: invalid %q", s)
	}
	*d = Decimal(s)
	return nil
}

type Item struct {
	SKU      string  `json:"sku" desc:"商品编码"`
	Name     string  `json:"name"`
	Quantity int     `json:"quantity"`
	Price    Decimal `json:"price"`
}

type Ticket struct {
	Customer string   `json:"customer" desc:"客户姓名"`
	OrderID  string   `json:"order_id"`
	Category string   `json:"category" enum:"refund,exchange,complaint,inquiry"`
	Priority string   `json:"priority" enum:"low,medium,high"`
	Summary  string   `json:"summary" desc:"一句话问题概述"`
	Items    []Item   `json:"items"`
	Refund   *Decimal `json:"refund_amount,omitempty" desc:"申请退款金额，无则省略"`
}

const dialog = `客户（王芳）：你好，我订单 SO-20261203-77 里的两件羊毛衫（SKU W-1029，单价 299.00）
有一件破洞了，另一件颜色也不对。我已经等了一周了，非常着急，想全部退款。`

func main() {
	llm := exampleutil.LLM(
		// 第 1 次：模型输出了说明文字而不是 JSON → 框架解析失败后自动要求重试。
		agenttest.TextReply("好的，我来整理一下这个工单的信息……"),
		// 第 2 次：用 ```json 代码块包裹的合法 JSON → 框架自动去掉包裹并解析。
		agenttest.TextReply("```json\n", `{"customer":"王芳","order_id":"SO-20261203-77","category":"refund",`,
			`"priority":"high","summary":"两件羊毛衫一件破洞一件色差，申请全额退款",`,
			`"items":[{"sku":"W-1029","name":"羊毛衫","quantity":2,"price":"299.00"}],"refund_amount":"598.00"}`, "\n```"),
	)

	ag, err := agentkit.New("ticket-extractor",
		agentkit.WithLLM(llm),
		agentkit.WithSystemPrompt("你是客服工单整理员，从对话中准确抽取工单字段，不要编造信息。"),
	)
	if err != nil {
		log.Fatal(err)
	}

	exampleutil.Title("从客服对话抽取工单")
	fmt.Println(dialog)

	ticket, err := agentkit.Generate[Ticket](context.Background(), ag, agentkit.RunRequest{Input: dialog},
		agentkit.WithMaxRetries(2), agentkit.WithSchemaName("ticket"))
	if err != nil {
		log.Fatal(err)
	}

	exampleutil.Title("抽取结果（强类型 Ticket）")
	fmt.Printf("客户：%s  订单：%s\n", ticket.Customer, ticket.OrderID)
	fmt.Printf("类别：%s  优先级：%s\n", ticket.Category, ticket.Priority)
	fmt.Printf("概述：%s\n", ticket.Summary)
	for _, it := range ticket.Items {
		fmt.Printf("  - %s %s × %d @ %s\n", it.SKU, it.Name, it.Quantity, it.Price)
	}
	if ticket.Refund != nil {
		fmt.Printf("申请退款：%s 元\n", *ticket.Refund)
	}

	if mock, ok := llm.(*agenttest.MockScriptedLLM); ok {
		fmt.Printf("\n（模型共被调用 %d 次：第 1 次输出无法解析，框架反馈错误后重试成功）\n", len(mock.Requests()))
	}
}
