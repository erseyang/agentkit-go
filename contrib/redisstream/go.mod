module go.qbxhub.com/agentkit-go/contrib/redisstream

go 1.24.0

toolchain go1.25.13

require (
	github.com/alicebob/miniredis/v2 v2.33.0
	github.com/redis/go-redis/v9 v9.22.0
	go.qbxhub.com/agentkit-go v0.9.1
)

require (
	github.com/alicebob/gopher-json v0.0.0-20200520072559-a9ecdc9d1d3a // indirect
	github.com/cespare/xxhash/v2 v2.3.0 // indirect
	github.com/yuin/gopher-lua v1.1.1 // indirect
	go.uber.org/atomic v1.11.0 // indirect
	golang.org/x/sys v0.30.0 // indirect
)

// 需要 v0.9.1 之后新增的接口与契约测试。根模块发布新版本后，改为依赖该版本并删除 replace。
replace go.qbxhub.com/agentkit-go => ../..
