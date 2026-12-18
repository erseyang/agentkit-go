// Package exampleutil 是示例程序共用的小工具。
//
// 默认使用脚本化的 MockScriptedLLM，无需网络与密钥即可运行；
// 设置 AGENTKIT_BASE_URL 后切换为 OpenAI 兼容的真实模型（如本地 Ollama: http://localhost:11434/v1）。
package exampleutil

import (
	"fmt"
	"iter"
	"os"
	"strings"

	agentkit "go.qbxhub.com/agentkit-go"
	"go.qbxhub.com/agentkit-go/adapter/openai"
	"go.qbxhub.com/agentkit-go/agenttest"
	"go.qbxhub.com/agentkit-go/port"
)

// LLM 返回真实模型（设置了 AGENTKIT_BASE_URL 时）或按 script 回复的脚本化模型。
func LLM(script ...agenttest.Reply) agentkit.LLM {
	if base := os.Getenv("AGENTKIT_BASE_URL"); base != "" {
		fmt.Println("[使用真实模型]", base, os.Getenv("AGENTKIT_MODEL"))
		return openai.New(openai.Config{
			BaseURL: base,
			APIKey:  os.Getenv("AGENTKIT_API_KEY"), // Ollama 等本地服务可不设
			Model:   os.Getenv("AGENTKIT_MODEL"),
			Capabilities: port.LLMCapabilities{
				NativeJSONSchema: os.Getenv("AGENTKIT_NATIVE_JSON_SCHEMA") == "1",
			},
		})
	}
	fmt.Println("[使用脚本化模型 MockScriptedLLM，设置 AGENTKIT_BASE_URL 可切换为真实模型]")
	return agenttest.NewMockScriptedLLM(script...)
}

// Title 打印小节标题。
func Title(s string) {
	fmt.Printf("\n===== %s =====\n", s)
}

// PrintEvents 把事件流打印成易读的形式，返回最终回复文本与错误。
func PrintEvents(events iter.Seq2[agentkit.StreamEvent, error]) (string, error) {
	var text strings.Builder
	inText := false
	for ev, err := range events {
		if err != nil {
			if inText {
				fmt.Println()
			}
			fmt.Printf("  ✗ 运行失败：%v\n", err)
			return text.String(), err
		}
		if ev.Type != agentkit.EventTextDelta && inText {
			fmt.Println()
			inText = false
		}
		switch ev.Type {
		case agentkit.EventRunStarted:
			fmt.Printf("  ▶ run %s 开始（%s）\n", short(ev.RunID), ev.Agent)
		case agentkit.EventRunResumed:
			fmt.Printf("  ▶ run %s 恢复执行\n", short(ev.RunID))
		case agentkit.EventApprovalRequested:
			fmt.Printf("  ⏸ [%s] %s 需要%s审批：%s\n", ev.Agent, ev.ToolCall.Name, modeName(ev.ApprovalMode), short(ev.ApprovalID))
		case agentkit.EventApprovalDecided:
			fmt.Printf("  ✍ 审批 %s 已由 %s 决策\n", short(ev.ApprovalID), ev.Approver)
		case agentkit.EventRunWaiting:
			if ev.Message != nil && ev.Message.Text() != "" {
				fmt.Printf("  🤖 %s\n", ev.Message.Text())
			}
			fmt.Printf("  ⏸ 运行挂起，等待审批 %v\n", shortAll(ev.ApprovalIDs))
		case agentkit.EventRunCancelled:
			fmt.Println("  ■ 已取消")
		case agentkit.EventRunExpired:
			fmt.Println("  ■ 审批已过期")
		case agentkit.EventContextCompacted:
			c := ev.Compaction
			fmt.Printf("  🗜 上下文压缩 L%d：%d → %d tokens（折叠 %d，摘要 %d 轮，裁剪 %d 轮）\n",
				c.Level, c.BeforeTokens, c.AfterTokens, c.Folded, c.Summarized, c.Dropped)
			if c.Error != "" {
				fmt.Printf("    ⚠ %s\n", c.Error)
			}
		case agentkit.EventKnowledgeRetrieved:
			r := ev.Retrieval
			if r.Error != "" {
				fmt.Printf("  📚 检索失败（%s）：%s\n", r.Mode, r.Error)
				break
			}
			fmt.Printf("  📚 检索（%s）「%s」命中 %d 条\n", r.Mode, r.Query, len(r.Chunks))
			for _, c := range r.Chunks {
				fmt.Printf("     [%d] %s %s（%.2f）\n", c.Index, c.Title, c.Source, c.Score)
			}
		case agentkit.EventReasoningDelta:
			fmt.Printf("  💭 %s\n", ev.Delta)
		case agentkit.EventTextDelta:
			if !inText {
				fmt.Print("  🤖 ")
				inText = true
			}
			fmt.Print(ev.Delta)
			text.WriteString(ev.Delta)
		case agentkit.EventToolCall:
			fmt.Printf("  🔧 [step %d] 调用 %s %s\n", ev.Step, ev.ToolCall.Name, ev.ToolCall.Arguments)
		case agentkit.EventToolResult:
			mark := "✓"
			if ev.ToolResult.IsError {
				mark = "✗"
			}
			via := ""
			if ev.Approver != "" {
				via = "（审批后执行）"
			}
			fmt.Printf("  %s %s%s → %s\n", mark, ev.ToolResult.Name, via, oneLine(ev.ToolResult.Content))
		case agentkit.EventRunCompleted:
			fmt.Printf("  ■ 完成，共 %d 步，tokens: prompt=%d completion=%d\n",
				ev.Step, ev.Usage.PromptTokens, ev.Usage.CompletionTokens)
		}
	}
	return text.String(), nil
}

func short(id string) string {
	if len(id) > 8 {
		return id[:8]
	}
	return id
}

func shortAll(ids []string) []string {
	out := make([]string, len(ids))
	for i, id := range ids {
		out[i] = short(id)
	}
	return out
}

func modeName(mode string) string {
	if mode == string(agentkit.ApprovalSync) {
		return "同步"
	}
	return "异步"
}

func oneLine(s string) string {
	s = strings.ReplaceAll(s, "\n", " ")
	if r := []rune(s); len(r) > 120 {
		return string(r[:120]) + "…"
	}
	return s
}
