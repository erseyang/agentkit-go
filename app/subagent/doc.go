// Package subagent 实现 AsSubAgentTool（M2）：把垂直子 Agent 包装为主控可调用的工具，
// 子 Agent 拥有独立上下文，复用父 Run 的共享 CallBudget，只向主控返回精简结论。
package subagent
