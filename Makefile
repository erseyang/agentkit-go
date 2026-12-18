.PHONY: all fmt vet test race deps examples integration ollama-test contrib contrib-tidy contrib-integration ci

all: ci

# 集成测试前加载本地 .env（若存在），模板见 .env.example
LOAD_ENV = set -a; [ ! -f .env ] || . ./.env; set +a;

fmt:
	@test -z "$$(gofmt -l .)" || (gofmt -l . && echo "run: gofmt -w ." && exit 1)

vet:
	go vet ./...
	go vet -tags integration ./...

test:
	go test ./...

race:
	go test -race ./...

deps:
	./scripts/check_deps.sh

examples:
	go build -o "$$(mktemp -d)" ./examples/...

# 真实调用外部 API 的测试，配置见 .env
integration:
	@$(LOAD_ENV) go test -tags integration -count=1 ./...

# 本地 Ollama（OpenAI 兼容接口）集成测试；OLLAMA_BASE_URL / OLLAMA_MODEL 可在 .env 中配置
ollama-test:
	@$(LOAD_ENV) go test -tags integration -count=1 -run Ollama -v ./adapter/openai/

# contrib/* 是独立子模块（各自的 go.mod 与第三方依赖），根目录的 ./... 不包含它们。
CONTRIB := $(shell find contrib -name go.mod -exec dirname {} \; 2>/dev/null | sort)

contrib:
	@set -e; for m in $(CONTRIB); do \
		echo "== $$m"; \
		(cd $$m && go mod tidy -diff && go vet ./... && go test -race ./...); \
	done

contrib-tidy:
	@for m in $(CONTRIB); do (cd $$m && go mod tidy); done

# contrib 子模块的真实调用测试（如百炼语音识别），配置见 .env
contrib-integration:
	@$(LOAD_ENV) set -e; for m in $(CONTRIB); do (cd $$m && go test -tags integration -count=1 -v -run Integration ./...); done

ci: fmt vet deps examples race contrib
