package runner

import (
	"cmp"
	"fmt"
	"maps"
	"slices"
	"strings"

	"go.qbxhub.com/agentkit-go/app/contextmgr"
	"go.qbxhub.com/agentkit-go/core/capability"
	"go.qbxhub.com/agentkit-go/core/run"
)

func hasExternal(refs []capability.Reference) bool {
	return slices.ContainsFunc(refs, func(r capability.Reference) bool { return r.External })
}

// citeResponse 为工具附带的引用编号，返回附有来源列表的结果内容。table 为空时不编号。
func citeResponse(tool string, resp capability.ToolResponse, table *run.RefTable, maxBytes int) (string, []run.RetrievedRef) {
	refs := make([]run.RetrievedRef, len(resp.References))
	size := len(resp.Content)
	for i, r := range resp.References {
		refs[i] = run.RetrievedRef{ID: cmp.Or(r.ID, r.Source), Title: r.Title, Source: r.Source,
			Metadata: maps.Clone(r.Metadata), Tool: tool, External: r.External}
		size += len(r.Text)
	}
	if table != nil {
		table.Assign(refs)
	}
	// 超出上限时均分给正文与各来源，保证来源列表本身不被截掉。
	limit := 0
	if maxBytes > 0 && size > maxBytes {
		limit = max(1, maxBytes/(len(refs)+1))
	}

	var b strings.Builder
	if resp.Content != "" {
		b.WriteString(contextmgr.TruncateToolOutput(resp.Content, limit))
		b.WriteString("\n\n")
	}
	b.WriteString("引用来源：")
	for i, r := range refs {
		mark := "-"
		if table != nil {
			mark = fmt.Sprintf("[%d]", r.Index)
		}
		// 标题与来源压成一行，避免外部内容借换行伪造其他编号。
		src := strings.Join(strings.Fields(cmp.Or(r.Source, r.ID)), " ")
		if title := strings.Join(strings.Fields(r.Title), " "); title != "" {
			src = strings.TrimSuffix(title+" · "+src, " · ")
		}
		fmt.Fprintf(&b, "\n%s 来源：%s", mark, src)
		if text := resp.References[i].Text; text != "" {
			b.WriteString("\n" + contextmgr.TruncateToolOutput(text, limit) + "\n")
		}
	}
	body := b.String()
	if resp.Untrusted {
		body = wrapUntrusted(body)
	}
	if table == nil {
		return body, refs
	}
	return contextmgr.CitedResult(body), refs
}
