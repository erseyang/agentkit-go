// Package contextmgr 负责上下文工程（M3）：Prompt 动静分离组装（静态前缀 + <runtime_context>）、
// 带回差的三级漏斗压缩（截断折叠 → 增量结构化摘要 → 整轮滑窗兜底），严格按 Turn 边界操作。
package contextmgr
