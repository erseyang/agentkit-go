// multi_agent_approval：门店补货协调员 + 库存 / 采购两个子 Agent，演示 M2 的运行实体与双模审批。
//
//   - AsSubAgentTool 主从委托：子 Agent 上下文隔离，与主控共享预算和发起人身份；
//   - Sync 审批：大额采购单需要主管审批，附带结构化预览；主控调用 wait_for_approvals 挂起；
//   - Async 审批：通知财务走异步工单，运行不等待，批准后由框架执行；
//   - Start + Subscribe：后台运行，事件按序号续读；挂起期间同一会话拒绝新运行；
//   - Decide 改参：主管把采购数量改小，改后的参数重过 Schema 与风控；
//   - BeforeResume：恢复执行前复核外部数据时效；Resume 后从挂起处继续。
package main

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log"
	"strconv"
	"time"

	agentkit "go.qbxhub.com/agentkit-go"
	"go.qbxhub.com/agentkit-go/agenttest"
	"go.qbxhub.com/agentkit-go/examples/internal/exampleutil"
)

// ---- 工具 ----

type stockQuery struct {
	SKU string `json:"sku" desc:"商品编码"`
}

type purchaseOrder struct {
	SKU       string `json:"sku" desc:"商品编码"`
	Quantity  int    `json:"quantity" desc:"采购数量"`
	UnitPrice int    `json:"unit_price" desc:"单价（元）"`
}

type financeNote struct {
	Message string `json:"message" desc:"通知内容"`
}

var checkStock = agentkit.NewTool("check_stock", "查询商品当前库存与安全库存",
	func(_ context.Context, in stockQuery) (map[string]any, error) {
		return map[string]any{"sku": in.SKU, "on_hand": 12, "safety_stock": 50}, nil
	})

var createPO = agentkit.NewTool("create_purchase_order", "创建采购单",
	func(ctx context.Context, in purchaseOrder) (map[string]any, error) {
		key, _ := agentkit.IdempotencyKey(ctx) // 业务侧用它防止重复下单
		fmt.Printf("    [业务系统] 创建采购单 %s × %d，幂等键 %s\n", in.SKU, in.Quantity, key)
		return map[string]any{"po": "PO-20261217-001", "sku": in.SKU, "quantity": in.Quantity}, nil
	},
	agentkit.WithActionKind(agentkit.ActionWrite),
	agentkit.BlockOnApproval(), // 采购结果是后续步骤的前提
)

var notifyFinance = agentkit.NewTool("notify_finance", "通知财务预留付款",
	func(_ context.Context, in financeNote) (string, error) {
		fmt.Printf("    [业务系统] 已通知财务：%s\n", in.Message)
		return "已通知", nil
	},
	agentkit.WithActionKind(agentkit.ActionWrite),
)

// ---- 风控：大额采购需要主管同步审批；通知财务走异步工单 ----

type restockPolicy struct{}

func (restockPolicy) CanUse(context.Context, agentkit.Principal, agentkit.ToolSpec, agentkit.ActionKind) bool {
	return true
}

func (restockPolicy) Evaluate(_ context.Context, _ agentkit.Principal, call agentkit.ToolCall, _ agentkit.ActionKind) (agentkit.Verdict, error) {
	switch call.Name {
	case "create_purchase_order":
		var po purchaseOrder
		if err := json.Unmarshal(call.Arguments, &po); err != nil {
			return agentkit.Verdict{}, err
		}
		total := po.Quantity * po.UnitPrice
		if total > 20000 {
			return agentkit.Verdict{Kind: agentkit.VerdictDeny, Reason: "单笔采购超过 2 万元，需走线下流程"}, nil
		}
		if total > 5000 {
			return agentkit.Verdict{
				Kind:   agentkit.VerdictRequireApproval,
				Mode:   agentkit.ApprovalSync,
				Reason: fmt.Sprintf("采购金额 %d 元超过 5000 元", total),
				Preview: &agentkit.ApprovalPreview{
					Summary: "新建采购单",
					Columns: []string{"商品", "数量", "单价", "金额"},
					Rows:    [][]string{{po.SKU, strconv.Itoa(po.Quantity), strconv.Itoa(po.UnitPrice), strconv.Itoa(total)}},
				},
			}, nil
		}
	case "notify_finance":
		return agentkit.Verdict{Kind: agentkit.VerdictRequireApproval, Mode: agentkit.ApprovalAsync, Reason: "财务通知需备案"}, nil
	}
	return agentkit.Verdict{Kind: agentkit.VerdictAllow}, nil
}

func main() {
	ctx := context.Background()
	policy := restockPolicy{}

	inventory := must(agentkit.New("inventory",
		agentkit.WithSystemPrompt("你是库存专家，查询库存后给出补货建议。"),
		agentkit.WithTools(checkStock),
		agentkit.WithLLM(exampleutil.LLM(
			agenttest.ToolReply(agenttest.Call("i1", "check_stock", stockQuery{"A100"})),
			agenttest.TextReply("A100 现有 12 件，低于安全库存 50 件，建议补货 100 件。"),
		)),
	))
	procurement := must(agentkit.New("procurement",
		agentkit.WithSystemPrompt("你是采购专家，按要求创建采购单。"),
		agentkit.WithTools(createPO),
		agentkit.WithPolicy(policy),
		agentkit.WithLLM(exampleutil.LLM(
			agenttest.ToolReply(agenttest.Call("p1", "create_purchase_order", purchaseOrder{"A100", 100, 80})),
			agenttest.TextReply("采购单 PO-20261217-001 已创建。"),
		)),
	))
	coordinator := must(agentkit.New("coordinator",
		agentkit.WithSystemPrompt("你是门店补货协调员，先问库存专家，再让采购专家下单并通知财务。"),
		agentkit.WithTools(
			agentkit.AsSubAgentTool(inventory, "库存专家：查询库存并给出补货建议"),
			agentkit.AsSubAgentTool(procurement, "采购专家：创建采购单"),
			notifyFinance,
		),
		agentkit.WithPolicy(policy),
		agentkit.WithBudget(agentkit.Budget{MaxSteps: 20}),
		agentkit.WithBeforeResume(func(_ context.Context, info agentkit.BeforeResumeInfo) error {
			fmt.Printf("    [BeforeResume] 复核 %s 的外部数据：库存未变化，继续执行\n", info.Approval.ToolName)
			return nil
		}),
		agentkit.WithLLM(exampleutil.LLM(
			agenttest.ToolReply(agenttest.Call("c1", "inventory", map[string]string{"task": "查询 A100 库存并给出补货数量"})),
			agenttest.ToolReply(
				agenttest.Call("c2", "procurement", map[string]string{"task": "为 A100 创建采购单：100 件，单价 80 元"}),
				agenttest.Call("c3", "notify_finance", financeNote{"A100 补货约 8000 元，请预留付款"}),
			),
			agenttest.ToolReply(agenttest.Call("c4", "wait_for_approvals", "{}")),
			agenttest.TextReply("补货已完成：采购单 PO-20261217-001 已按主管批准的数量下单，财务通知已提交审批。"),
		)),
	))

	manager := agentkit.Principal{Subject: "store-manager-7", Roles: []string{"manager"}}
	const session = "store-7"

	exampleutil.Title("1. 后台启动，订阅事件")
	runID, err := coordinator.Start(ctx, agentkit.RunRequest{SessionID: session, Input: "A100 快卖完了，帮我补货", Principal: manager})
	check(err)
	lastSeq := printUntilEnd(coordinator, runID, 0)

	exampleutil.Title("2. 挂起期间，同一会话的新请求被拒绝")
	_, err = coordinator.Run(ctx, agentkit.RunRequest{SessionID: session, Input: "顺便查下 B200", Principal: manager})
	fmt.Println("  →", err, errors.Is(err, agentkit.ErrSessionWaiting))

	exampleutil.Title("3. 审批卡片")
	approvals, err := coordinator.ListApprovals(ctx, runID)
	check(err)
	for _, ap := range approvals {
		fmt.Printf("  [%s] %s 审批 %s：%s（%s）\n", ap.Mode, ap.Agent, short(ap.ID), ap.ToolName, ap.Reason)
		fmt.Printf("      参数 %s，触发链路 %v，%s 过期\n", ap.Args, ap.TriggerChain, ap.ExpiresAt.Format(time.DateTime))
		if p := ap.Preview; p != nil {
			fmt.Printf("      预览：%s %v %v\n", p.Summary, p.Columns, p.Rows)
		}
	}

	exampleutil.Title("4. 主管决策")
	for _, ap := range approvals {
		d := agentkit.Decision{Approve: true, Approver: "supervisor-li"}
		if ap.ToolName == "create_purchase_order" {
			d.Comment = "先补 80 件"
			d.ModifiedArgs = json.RawMessage(`{"sku":"A100","quantity":80,"unit_price":80}`)
		}
		decided, err := coordinator.Decide(ctx, ap.ID, d)
		check(err)
		fmt.Printf("  %s %s → %s", ap.Mode, ap.ToolName, decided.Status)
		if decided.Executed {
			fmt.Printf("，已执行：%s", decided.Result) // Async 审批批准即执行
		}
		fmt.Println()
	}

	exampleutil.Title("5. 恢复运行，从挂起处的序号继续订阅")
	check(coordinator.Resume(ctx, runID))
	printUntilEnd(coordinator, runID, lastSeq)

	rec, err := coordinator.GetRun(ctx, runID)
	check(err)
	fmt.Printf("\n运行状态：%s，最终回复：%s\n", rec.Status, rec.FinalAnswer)
	check(coordinator.Shutdown(ctx))
}

// printUntilEnd 订阅并打印事件，返回最后的序号（断线重连时从这里续读）。
func printUntilEnd(ag *agentkit.Agent, runID string, after uint64) uint64 {
	last := after
	events := func(yield func(agentkit.StreamEvent, error) bool) {
		for ev, err := range ag.Subscribe(context.Background(), runID, after) {
			if ev.Seq > 0 {
				last = ev.Seq
			}
			if !yield(ev, err) {
				return
			}
		}
	}
	_, _ = exampleutil.PrintEvents(events)
	return last
}

func short(id string) string { return id[:8] }

func must[T any](v T, err error) T {
	check(err)
	return v
}

func check(err error) {
	if err != nil {
		log.Fatal(err)
	}
}
