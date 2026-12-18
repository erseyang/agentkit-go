module go.qbxhub.com/agentkit-go/contrib/pgvector

go 1.23.0

toolchain go1.25.13

require (
	github.com/jackc/pgx/v5 v5.7.6
	go.qbxhub.com/agentkit-go v0.0.0
)

require (
	github.com/jackc/pgpassfile v1.0.0 // indirect
	github.com/jackc/pgservicefile v0.0.0-20240606120523-5a60cdf6a761 // indirect
	github.com/jackc/puddle/v2 v2.2.2 // indirect
	golang.org/x/crypto v0.37.0 // indirect
	golang.org/x/sync v0.13.0 // indirect
	golang.org/x/text v0.24.0 // indirect
)

// 开发期指向本仓库根模块；发布时随根模块打 tag 后去掉。
replace go.qbxhub.com/agentkit-go => ../..
