GO ?= go
COMPOSE ?= docker compose --env-file .env -f deploy/docker-compose.yml
GOBIN := $(shell $(GO) env GOPATH)/bin
BUF ?= $(GOBIN)/buf
SQLC ?= $(GOBIN)/sqlc
GOLANGCI_LINT ?= $(GOBIN)/golangci-lint

VERSION ?= $(shell git describe --tags --always --dirty 2>/dev/null || echo dev)
LDFLAGS := -X github.com/vovkqw/notifyhub/internal/version.Version=$(VERSION)

.DEFAULT_GOAL := help

.PHONY: help build test test-race test-integration coverage check lint fmt proto sqlc migrate-up migrate-down migrate-status migrate-version replay up down down-v ps e2e bench

help: ## Показать цели
	@grep -E '^[a-zA-Z0-9_-]+:.*?## ' $(MAKEFILE_LIST) | awk 'BEGIN {FS = ":.*?## "}; {printf "  %-16s %s\n", $$1, $$2}'

build: ## Собрать api, outbox, worker, migrate и replay
	mkdir -p bin
	$(GO) build -ldflags "$(LDFLAGS)" -o bin/api ./cmd/api
	$(GO) build -ldflags "$(LDFLAGS)" -o bin/outbox ./cmd/outbox
	$(GO) build -ldflags "$(LDFLAGS)" -o bin/worker ./cmd/worker
	$(GO) build -ldflags "$(LDFLAGS)" -o bin/migrate ./cmd/migrate
	$(GO) build -ldflags "$(LDFLAGS)" -o bin/replay ./cmd/replay

test: ## Запустить unit-тесты
	$(GO) test ./...

check: ## Быстрые локальные проверки без Docker
	@test -z "$$(gofmt -l cmd internal tools)"
	$(GO) vet ./...
	$(GO) test -race -count=1 ./...
	$(GO) build ./...

test-race: ## Запустить тесты с race detector
	$(GO) test -race -count=1 ./...

test-integration: ## Запустить integration-тесты в testcontainers
	$(GO) test -tags=integration -race -count=1 -timeout 10m ./...

coverage: ## Проверить coverage domain и overall
	bash scripts/coverage.sh

lint: ## Запустить golangci-lint
	$(GOLANGCI_LINT) run ./...

fmt: ## Форматировать Go
	$(GO) fmt ./...

proto: ## Проверить и сгенерировать proto
	PATH="$(GOBIN):$$PATH" $(BUF) lint
	PATH="$(GOBIN):$$PATH" $(BUF) generate

sqlc: ## Сгенерировать код БД
	$(SQLC) generate

migrate-up: ## Применить миграции
	@test -f .env || { echo "error: .env not found; copy .env.example to .env" >&2; exit 1; }
	@set -a; . ./.env; set +a; $(GO) run ./cmd/migrate up

migrate-down: ## Откатить все миграции
	@test -f .env || { echo "error: .env not found; copy .env.example to .env" >&2; exit 1; }
	@set -a; . ./.env; set +a; $(GO) run ./cmd/migrate down

migrate-status: ## Показать применённые миграции
	@test -f .env || { echo "error: .env not found; copy .env.example to .env" >&2; exit 1; }
	@set -a; . ./.env; set +a; $(GO) run ./cmd/migrate status

migrate-version: ## Показать версию миграций
	@test -f .env || { echo "error: .env not found; copy .env.example to .env" >&2; exit 1; }
	@set -a; . ./.env; set +a; $(GO) run ./cmd/migrate version

replay: ## Запустить replay сообщений из DLQ
	@test -f .env || { echo "error: .env not found; copy .env.example to .env" >&2; exit 1; }
	@set -a; . ./.env; set +a; $(GO) run ./cmd/replay $(ARGS)

up: ## Поднять локальный стек
	$(COMPOSE) up -d --build --wait

down: ## Остановить локальный стек
	$(COMPOSE) down

down-v: ## Остановить локальный стек и удалить volume
	$(COMPOSE) down -v

ps: ## Показать статус стека
	$(COMPOSE) ps

e2e: ## Запустить e2e
	bash scripts/e2e.sh

bench: ## Запустить нагрузочные тесты (ARGS=create|outbox|worker|backpressure|soak|all)
	PATH="$(GOBIN):$$PATH" bash scripts/load.sh $(ARGS)
