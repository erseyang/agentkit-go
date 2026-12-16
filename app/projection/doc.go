// Package projection 把领域事件统一投影为前端 StreamEvent（带 schema_version）、
// 安全 AuditEntry（经 Redactor 脱敏）与 Observer 指标/链路，保证三方数据一致（M2）。
package projection
