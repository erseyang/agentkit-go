package gemini

import (
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"io"
	"net/http"
	"strings"

	"go.qbxhub.com/agentkit-go/adapter/internal/llmhttp"
	"go.qbxhub.com/agentkit-go/core/conversation"
	"go.qbxhub.com/agentkit-go/port"
)

type wireResponse struct {
	Candidates []struct {
		Content       wireContent `json:"content"`
		FinishReason  string      `json:"finishReason"`
		FinishMessage string      `json:"finishMessage"`
	} `json:"candidates"`
	PromptFeedback struct {
		BlockReason string `json:"blockReason"`
	} `json:"promptFeedback"`
	UsageMetadata *wireUsage `json:"usageMetadata"`
	Error         *wireError `json:"error"`
}

type wireUsage struct {
	Prompt     int `json:"promptTokenCount"`
	ToolPrompt int `json:"toolUsePromptTokenCount"`
	Cached     int `json:"cachedContentTokenCount"`
	Candidates int `json:"candidatesTokenCount"`
	Thoughts   int `json:"thoughtsTokenCount"`
}

// domain：candidatesTokenCount 不含思考 Token，这里计入输出总量。
func (u *wireUsage) domain() *conversation.Usage {
	return &conversation.Usage{
		PromptTokens:     u.Prompt + u.ToolPrompt,
		CompletionTokens: u.Candidates + u.Thoughts,
		CachedTokens:     u.Cached,
		ReasoningTokens:  u.Thoughts,
	}
}

func readStream(r io.Reader, emit func(port.ChatChunk) bool) error {
	var (
		calls          []conversation.ToolCall
		log            partLog
		text           strings.Builder
		usage          *conversation.Usage
		finish, detail string
		blocked        bool
		stopped        bool
	)
	err := llmhttp.ReadSSE(r, func(data string) (bool, error) {
		var ch wireResponse
		if err := json.Unmarshal([]byte(data), &ch); err != nil {
			return false, llmhttp.Malformed(provider, err)
		}
		if ch.Error != nil {
			return false, ch.Error.unified(http.StatusOK)
		}
		if ch.UsageMetadata != nil {
			usage = ch.UsageMetadata.domain()
		}
		if ch.PromptFeedback.BlockReason != "" {
			blocked = true
		}
		if len(ch.Candidates) == 0 {
			return true, nil
		}
		cand := ch.Candidates[0]
		for _, p := range cand.Content.Parts {
			switch {
			case p.FunctionCall != nil:
				fc := p.FunctionCall
				id := fc.ID
				if id == "" {
					id = newCallID()
				}
				calls = append(calls, conversation.ToolCall{ID: id, Name: fc.Name, Arguments: llmhttp.ObjectArgs(fc.Args)})
				log.addCall(id, fc.ID != "", p.ThoughtSignature)
			case p.Text != nil:
				out := port.ChatChunk{TextDelta: *p.Text}
				if p.Thought {
					out = port.ChatChunk{ReasoningDelta: *p.Text}
					log.addThought(*p.Text, p.ThoughtSignature)
				} else {
					text.WriteString(*p.Text)
					log.addText(len(*p.Text), p.ThoughtSignature)
				}
				if *p.Text != "" && !emit(out) {
					stopped = true
					return false, nil
				}
			case p.ThoughtSignature != "": // 只带签名、没有内容的 part
				log.addText(0, p.ThoughtSignature)
			}
		}
		if cand.FinishReason != "" && cand.FinishReason != "FINISH_REASON_UNSPECIFIED" {
			finish, detail = cand.FinishReason, cand.FinishMessage
		}
		return true, nil // 结束原因之后仍可能有用量，读到流结束
	})
	if err != nil || stopped {
		return err
	}
	if finish == "" && !blocked {
		return llmhttp.Truncated(provider)
	}

	final := port.ChatChunk{Usage: usage, FinishReason: finishReason(finish, blocked, len(calls) > 0)}
	complete := finish == "STOP"
	if complete {
		final.ToolCalls = calls
	}
	if complete || len(calls) == 0 {
		final.ProviderMeta = encodeMeta(text.String(), log.parts)
	}
	if !emit(final) {
		return nil
	}
	return finishError(finish, detail, len(calls) > 0)
}

func finishReason(s string, blocked, hasCalls bool) string {
	switch s {
	case "STOP":
		if hasCalls {
			return port.FinishToolCalls
		}
		return port.FinishStop
	case "MAX_TOKENS":
		return port.FinishLength
	case "SAFETY", "RECITATION", "BLOCKLIST", "PROHIBITED_CONTENT", "SPII":
		return port.FinishContentFilter
	case "":
		if blocked {
			return port.FinishContentFilter
		}
	}
	return strings.ToLower(s)
}

// finishError 处理响应正常结束但结果不可用的情况，避免上层把它当成最终答复。
func finishError(finish, detail string, hasCalls bool) error {
	pe := &port.ProviderError{Provider: provider, StatusCode: http.StatusOK, Code: finish, Message: detail}
	switch {
	case finish == "MALFORMED_FUNCTION_CALL", finish == "UNEXPECTED_TOOL_CALL", finish == "TOO_MANY_TOOL_CALLS", finish == "MALFORMED_RESPONSE":
		pe.Kind, pe.Retryable = port.ErrorServer, true
	case finish == "MISSING_THOUGHT_SIGNATURE":
		pe.Kind = port.ErrorBadRequest
	case finish == "MAX_TOKENS" && hasCalls:
		pe.Kind = port.ErrorBadRequest
		pe.Message = "output was cut off during a tool call; raise MaxTokens"
	default:
		return nil
	}
	if pe.Message == "" {
		pe.Message = "model returned no usable output"
	}
	return pe
}

// newCallID 为没有 ID 的函数调用（Gemini 3 之前的模型）生成 ID，在会话内保持唯一。
func newCallID() string {
	var b [8]byte
	_, _ = rand.Read(b[:])
	return "call_" + hex.EncodeToString(b[:])
}
