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
			fmt.Printf("  ▶ run %s 开始\n", ev.RunID[:8])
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
			fmt.Printf("  %s [step %d] %s → %s\n", mark, ev.Step, ev.ToolResult.Name, oneLine(ev.ToolResult.Content))
		case agentkit.EventRunCompleted:
			fmt.Printf("  ■ 完成，共 %d 步，tokens: prompt=%d completion=%d\n",
				ev.Step, ev.Usage.PromptTokens, ev.Usage.CompletionTokens)
		}
	}
	return text.String(), nil
}

func oneLine(s string) string {
	s = strings.ReplaceAll(s, "\n", " ")
	if r := []rune(s); len(r) > 120 {
		return string(r[:120]) + "…"
	}
	return s
}
