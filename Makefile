GO ?= go
COMPOSE ?= docker compose -f deploy/docker-compose.yml
GOBIN := $(shell $(GO) env GOPATH)/bin
BUF ?= $(GOBIN)/buf
SQLC ?= $(GOBIN)/sqlc
GOLANGCI_LINT ?= $(GOBIN)/golangci-lint

VERSION ?= $(shell git describe --tags --always --dirty 2>/dev/null || echo dev)
LDFLAGS := -X github.com/vovkqw/notifyhub/internal/version.Version=$(VERSION)

.DEFAULT_GOAL := help

.PHONY: help build test test-race lint fmt proto sqlc migrate-up migrate-down up down ps e2e bench

help: ## List available targets
	@grep -E '^[a-zA-Z0-9_-]+:.*?## ' $(MAKEFILE_LIST) | awk 'BEGIN {FS = ":.*?## "}; {printf "  %-16s %s\n", $$1, $$2}'

build: ## Build the API binary
	mkdir -p bin
	$(GO) build -ldflags "$(LDFLAGS)" -o bin/api ./cmd/api

test: ## Run unit tests
	$(GO) test ./...

test-race: ## Run tests with the race detector
	$(GO) test -race -count=1 ./...

lint: ## Run golangci-lint
	$(GOLANGCI_LINT) run ./...

fmt: ## Format Go sources
	$(GO) fmt ./...

proto: ## Lint protobuf definitions
	$(BUF) lint

sqlc: ## Generate database code
	$(SQLC) generate

migrate-up: ## Apply database migrations
	$(GO) run ./cmd/migrate up

migrate-down: ## Roll back database migrations
	$(GO) run ./cmd/migrate down

up: ## Start the local stack
	$(COMPOSE) up -d

down: ## Stop the local stack
	$(COMPOSE) down

ps: ## Show local stack status
	$(COMPOSE) ps

e2e: ## Run end-to-end tests
	bash scripts/e2e.sh

bench: ## Run load benchmarks
	bash scripts/load.sh
