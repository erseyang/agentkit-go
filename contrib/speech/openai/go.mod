module go.qbxhub.com/agentkit-go/contrib/speech/openai

go 1.23

toolchain go1.25.13

require go.qbxhub.com/agentkit-go v0.0.0

require github.com/coder/websocket v1.8.15

// 开发期指向本仓库根模块；发布时随根模块打 tag 后去掉。
replace go.qbxhub.com/agentkit-go => ../../..
