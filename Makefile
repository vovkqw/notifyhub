GO ?= go
COMPOSE ?= docker compose --env-file .env -f deploy/docker-compose.yml
GOBIN := $(shell $(GO) env GOPATH)/bin
BUF ?= $(GOBIN)/buf
SQLC ?= $(GOBIN)/sqlc
GOLANGCI_LINT ?= $(GOBIN)/golangci-lint

VERSION ?= $(shell git describe --tags --always --dirty 2>/dev/null || echo dev)
LDFLAGS := -X github.com/vovkqw/notifyhub/internal/version.Version=$(VERSION)

.DEFAULT_GOAL := help

.PHONY: help build test test-race lint fmt proto sqlc migrate-up migrate-down migrate-status migrate-version up down down-v ps e2e bench

help: ## List available targets
	@grep -E '^[a-zA-Z0-9_-]+:.*?## ' $(MAKEFILE_LIST) | awk 'BEGIN {FS = ":.*?## "}; {printf "  %-16s %s\n", $$1, $$2}'

build: ## Build the API and migrate binaries
	mkdir -p bin
	$(GO) build -ldflags "$(LDFLAGS)" -o bin/api ./cmd/api
	$(GO) build -ldflags "$(LDFLAGS)" -o bin/migrate ./cmd/migrate

test: ## Run unit tests
	$(GO) test ./...

test-race: ## Run tests with the race detector
	$(GO) test -race -count=1 ./...

lint: ## Run golangci-lint
	$(GOLANGCI_LINT) run ./...

fmt: ## Format Go sources
	$(GO) fmt ./...

proto: ## Lint and generate protobuf code
	PATH="$(GOBIN):$$PATH" $(BUF) lint
	PATH="$(GOBIN):$$PATH" $(BUF) generate

sqlc: ## Generate database code
	$(SQLC) generate

migrate-up: ## Apply database migrations
	@test -f .env || { echo "error: .env not found; copy .env.example to .env" >&2; exit 1; }
	@set -a; . ./.env; set +a; $(GO) run ./cmd/migrate up

migrate-down: ## Roll back all database migrations
	@test -f .env || { echo "error: .env not found; copy .env.example to .env" >&2; exit 1; }
	@set -a; . ./.env; set +a; $(GO) run ./cmd/migrate down

migrate-status: ## Show applied database migrations
	@test -f .env || { echo "error: .env not found; copy .env.example to .env" >&2; exit 1; }
	@set -a; . ./.env; set +a; $(GO) run ./cmd/migrate status

migrate-version: ## Show current database migration version
	@test -f .env || { echo "error: .env not found; copy .env.example to .env" >&2; exit 1; }
	@set -a; . ./.env; set +a; $(GO) run ./cmd/migrate version

up: ## Start the local stack
	$(COMPOSE) up -d --wait

down: ## Stop the local stack
	$(COMPOSE) down

down-v: ## Stop the local stack and delete its volumes
	$(COMPOSE) down -v

ps: ## Show local stack status
	$(COMPOSE) ps

e2e: ## Run end-to-end tests
	bash scripts/e2e.sh

bench: ## Run load benchmarks
	bash scripts/load.sh
