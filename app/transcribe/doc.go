// Package transcribe 是流式转写会话层（M1.5）：帧序号去重、断线续传、
// 厂商单连接时长耗尽自动续接与时间轴拼接，保证输出分段不丢、不重、单调连续。
package transcribe
