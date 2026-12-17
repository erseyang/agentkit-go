// skills_context 演示 M3 的上下文工程：版本化 Skill、运行时上下文与回差式压缩。
//
// 要点：
//   - SKILL.md 通过 embed.FS 打包进二进制；系统提示只常驻“名称 + 描述”目录，
//     模型需要时调用内置 load_skill 读取正文，运行内锁定版本；
//   - WithRuntimeContext 注入登录人与时间，放在本轮用户消息里，系统提示前缀保持不变；
//   - WithContextConfig 配置窗口与水位：超过触发水位时依次折叠老轮次的大块工具输出 /
//     Skill 正文、用轻量模型把早期轮次并入摘要，必要时整轮裁剪；摘要与游标写回会话。
//
// 运行：go run ./examples/skills_context
package main

import (
	"context"
	"embed"
	"fmt"
	"log"
	"strings"
	"time"

	agentkit "go.qbxhub.com/agentkit-go"
	"go.qbxhub.com/agentkit-go/agenttest"
	"go.qbxhub.com/agentkit-go/core/conversation"
	"go.qbxhub.com/agentkit-go/examples/internal/exampleutil"
)

//go:embed skills
var skillFS embed.FS

type orderArgs struct {
	Order string `json:"order" desc:"订单号"`
}

func main() {
	ctx := context.Background()

	skills, err := agentkit.NewFSSkillProvider(skillFS, "skills")
	if err != nil {
		log.Fatal(err)
	}

	// 查询订单的工具返回较长的明细，老轮次里会被一级压缩折叠。
	getOrder := agentkit.NewTool("get_order", "查询订单详情与物流轨迹",
		func(ctx context.Context, in orderArgs) (map[string]any, error) {
			var track []string
			for i := 1; i <= 20; i++ {
				track = append(track, fmt.Sprintf("2026-12-%02d 10:%02d 包裹到达第 %d 个转运中心，正在分拣", i, i, i))
			}
			return map[string]any{"order": in.Order, "status": "已签收", "amount": 1200, "tracking": track}, nil
		})

	long := strings.Repeat("（此处为较长的解释说明，用于模拟真实对话中的大段回复。）", 6)
	llm := exampleutil.LLM(
		// 第 1 轮：查订单 → 读取退款 SOP → 回复。
		agenttest.ToolReply(agenttest.Call("c1", "get_order", orderArgs{"SO-1001"})),
		agenttest.ToolReply(agenttest.Call("c2", agentkit.LoadSkillToolName, `{"name":"refund_policy"}`)),
		agenttest.TextReply("订单 SO-1001 退款金额 1200 元，超过 500 元需主管审批，预计 1 个工作日内处理。"),
		// 第 2、3 轮：普通问答。
		agenttest.TextReply("关于发票：已开票订单退款前需要先红冲原发票。"+long),
		agenttest.TextReply("物流方面：包裹已签收，签收时间为 12 月 20 日。"+long),
		// 第 4 轮：触发压缩后继续回答，早期细节来自摘要。
		agenttest.TextReply("您之前咨询的是订单 SO-1001 的 1200 元退款，目前在等待主管审批。"),
	)
	// 摘要用的轻量模型（真实环境可换成更便宜的小模型）。脚本中每次压缩消耗一条回复。
	summary := func(done string) agenttest.Reply {
		return agenttest.TextReply("## 用户目标\n为订单 SO-1001 办理退款\n## 关键实体与标识\n订单 SO-1001；金额 1200 元\n" +
			"## 已完成的操作与结果\n" + done + "\n## 未决事项\n等待主管审批\n## 用户偏好与约束\n无")
	}
	summarizer := exampleutil.LLM(
		summary("已查询订单（已签收），已按退款 SOP 告知需主管审批"),
		summary("已查询订单（已签收），已按退款 SOP 告知需主管审批；已说明退款前需红冲发票"),
		summary("已查询订单（已签收），已按退款 SOP 告知需主管审批；已说明需红冲发票；已告知包裹已签收"),
	)

	sessions := conversation.NewMemorySessionRepository()
	agent, err := agentkit.New("support",
		agentkit.WithLLM(llm),
		agentkit.WithSystemPrompt("你是电商售后客服，回答简洁、准确。"),
		agentkit.WithTools(getOrder),
		agentkit.WithSkills(skills),
		agentkit.WithRuntimeContext(func(_ context.Context, p agentkit.Principal) string {
			return fmt.Sprintf("当前客服：%s\n当前时间：%s", p.Subject, time.Now().Format("2006-01-02 15:04"))
		}),
		agentkit.WithStores(agentkit.Stores{Sessions: sessions}),
		// 窗口故意设得很小，便于在几轮内观察到压缩。
		agentkit.WithContextConfig(agentkit.ContextConfig{
			ContextWindow:   1200,
			KeepRecentTurns: 1,
			Summarizer:      summarizer,
		}),
	)
	if err != nil {
		log.Fatal(err)
	}

	inputs := []string{
		"客户要给订单 SO-1001 退款，帮我看下怎么处理",
		"那发票怎么办？",
		"物流是什么情况？",
		"总结一下这位客户的诉求和进度",
	}
	for i, in := range inputs {
		exampleutil.Title(fmt.Sprintf("第 %d 轮：%s", i+1, in))
		req := agentkit.RunRequest{SessionID: "chat-1", Input: in, Principal: agentkit.Principal{Subject: "客服小王"}}
		if _, err := exampleutil.PrintEvents(agent.RunStream(ctx, req)); err != nil {
			log.Fatal(err)
		}
	}

	s, err := sessions.Get(ctx, "chat-1")
	if err != nil {
		log.Fatal(err)
	}
	exampleutil.Title("会话状态")
	fmt.Printf("共 %d 轮，摘要游标 %d（之前的轮次已并入摘要，只作留档）\n摘要：\n%s\n", len(s.Turns), s.SummaryCursor, s.Summary)
}
