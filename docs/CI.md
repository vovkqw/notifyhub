# CI

Workflow: `.github/workflows/ci.yml`. Запускается на `push`/`pull_request` в `main`
и вручную через `workflow_dispatch`.

Jobs:

| Job | Проверки |
|---|---|
| `Lint` | `gofmt`, `go vet`, `buf lint`, `buf breaking` на PR, `golangci-lint` |
| `Unit` | `go test -race -count=1 ./...`, coverage thresholds, artifact `coverage` |
| `Integration` | testcontainers: PostgreSQL, RabbitMQ, MailHog, `-tags=integration` |
| `E2E` | полный compose-сценарий `make e2e` |
| `Build` | `docker buildx build` для `api`, `outbox`, `worker`, `migrate`, `replay` |
| `Security` | `go mod verify`, `govulncheck`, `gitleaks` |

Особенности:
- `concurrency` отменяет устаревшие прогоны одной ветки.
- `permissions: contents: read`; секреты в workflow не используются.
- Go-кеш управляется `actions/setup-go` с ключом по `go.sum`; buf кешируется
  отдельно в `~/.cache/buf`.
- `buf breaking` запускается только на PR и сравнивает с `origin/<base_ref>`.
- `Integration` и `E2E` запускаются только в CI, не в pre-commit.
- `govulncheck` и `gitleaks` используют `go.mod`/`.gitleaks.toml`; allowlist
  в `.gitleaks.toml` узкий: README, RUNBOOK, `.env.example` и два тестовых
  файла с dev-ключами.

Локальные аналоги:

```sh
make lint
make test-race
make test-integration
make e2e
mkdir -p bin
for target in api outbox worker migrate replay; do
  docker buildx build --target "$target" --tag "notifyhub-$target:ci" .
done
go mod verify
govulncheck ./...
gitleaks detect --source . --config .gitleaks.toml --redact --verbose
```

Branch protection (repository setting, не файл в git):
- require status checks `Lint`, `Unit`, `Integration`, `E2E`, `Build`, `Security`;
- require branches to be up to date before merge;
- запретить direct push в `main`;
- optional: require pull request review.
