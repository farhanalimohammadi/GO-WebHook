MODULE := github.com/farhanalimohammadi/GO-WebHook
BIN_DIR := bin
SERVICES := api relay worker scheduler

VERSION ?= $(shell git describe --tags --always --dirty 2>/dev/null || echo "dev")
GIT_COMMIT ?= $(shell git rev-parse --short HEAD 2>/dev/null || echo "none")
BUILD_TIME ?= $(shell date -u +"%Y-%m-%dT%H:%M:%SZ")

LDFLAGS := -s -w \
	-X $(MODULE)/internal/platform/buildinfo.Version=$(VERSION) \
	-X $(MODULE)/internal/platform/buildinfo.GitCommit=$(GIT_COMMIT) \
	-X $(MODULE)/internal/platform/buildinfo.BuildTime=$(BUILD_TIME)

COMPOSE_DEV := docker compose -f deploy/compose/docker-compose.dev.yml
DATABASE_URL ?= postgres://webhook:webhook@localhost:5432/webhook?sslmode=disable

.PHONY: help dev-up dev-down lint fmt test test-int build clean vuln sqlc migrate-up migrate-down

help: ## Show available targets
	@grep -E '^[a-zA-Z0-9_-]+:.*?## .*$$' $(MAKEFILE_LIST) | awk 'BEGIN {FS = ":.*?## "}; {printf "  \033[36m%-16s\033[0m %s\n", $$1, $$2}'

dev-up: ## Start local Postgres and Redis and wait until healthy
	$(COMPOSE_DEV) up -d --wait

dev-down: ## Stop local Postgres and Redis
	$(COMPOSE_DEV) down

lint: ## Run golangci-lint with strict architectural & security rules
	golangci-lint run ./...

fmt: ## Format Go source files
	golangci-lint fmt ./...

test: ## Run fast unit tests with race detector and randomized order
	go test -race -shuffle=on -count=1 ./...

test-int: ## Run integration tests (requires Docker for testcontainers-go)
	go test -race -tags=integration -count=1 ./...

build: ## Build all 4 service binaries with injected buildinfo
	@mkdir -p $(BIN_DIR)
	@for svc in $(SERVICES); do \
		echo "Building $(BIN_DIR)/$$svc ..."; \
		CGO_ENABLED=0 go build -trimpath -ldflags "$(LDFLAGS)" -o $(BIN_DIR)/$$svc ./cmd/$$svc; \
	done

clean: ## Remove built binaries
	rm -rf $(BIN_DIR)

vuln: ## Run govulncheck against Go dependencies
	govulncheck ./...

sqlc: ## Generate type-safe SQL code using sqlc (Phase 1+)
	sqlc generate

migrate-up: ## Apply all up database migrations
	migrate -path migrations -database "$(DATABASE_URL)" up

migrate-down: ## Roll back the latest database migration
	migrate -path migrations -database "$(DATABASE_URL)" down 1
