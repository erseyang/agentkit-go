// Package clone 提供内存仓储共用的深拷贝工具。
package clone

import "encoding/json"

// JSON 通过 JSON 往返深拷贝。聚合都是可 JSON 序列化的纯数据。
func JSON[T any](v *T) *T {
	b, err := json.Marshal(v)
	if err != nil {
		panic("clone: " + err.Error())
	}
	out := new(T)
	if err := json.Unmarshal(b, out); err != nil {
		panic("clone: " + err.Error())
	}
	return out
}
