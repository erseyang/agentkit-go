module go.qbxhub.com/agentkit-go/contrib/mcp

go 1.23.0

toolchain go1.25.13

require go.qbxhub.com/agentkit-go v0.0.0

require (
	github.com/google/jsonschema-go v0.4.2 // indirect
	github.com/modelcontextprotocol/go-sdk v1.3.1
	github.com/segmentio/asm v1.1.3 // indirect
	github.com/segmentio/encoding v0.5.3 // indirect
	github.com/yosida95/uritemplate/v3 v3.0.2 // indirect
	golang.org/x/oauth2 v0.30.0 // indirect
	golang.org/x/sys v0.35.0 // indirect
)

// 开发期指向本仓库根模块；发布时随根模块打 tag 后去掉。
replace go.qbxhub.com/agentkit-go => ../..
