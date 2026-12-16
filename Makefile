.PHONY: all fmt vet test race deps examples integration ci

all: ci

fmt:
	@test -z "$$(gofmt -l .)" || (gofmt -l . && echo "run: gofmt -w ." && exit 1)

vet:
	go vet ./...

test:
	go test ./...

race:
	go test -race ./...

deps:
	./scripts/check_deps.sh

examples:
	go build -o "$$(mktemp -d)" ./examples/...

# 真实调用外部 API 的测试，需配置密钥
integration:
	go test -tags integration ./...

ci: fmt vet deps examples race
