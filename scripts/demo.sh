#!/usr/bin/env bash
set -euo pipefail

ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
cd "$ROOT"

export COMPOSE_PROGRESS=plain
export DOCKER_CLI_HINTS=false

API_URL="${API_URL:-http://localhost:8081}"
RECEIVER_URL="${RECEIVER_URL:-http://localhost:8090}"

COMPOSE=(docker compose --env-file .env -f deploy/docker-compose.yml -f deploy/docker-compose.e2e.yml)
DEMO_COMPOSE=("${COMPOSE[@]}" --profile demo)

say() {
	printf '\n[demo] %s\n' "$*"
}

wait_http() {
	local url="$1"
	local expected="$2"
	local deadline=$((SECONDS + 60))

	while [ "$SECONDS" -lt "$deadline" ]; do
		local code
		code="$(curl -sS -o /dev/null -w '%{http_code}' "$url" 2>/dev/null || true)"
		[ "$code" = "$expected" ] && return 0
		sleep 0.2
	done
	die "timeout waiting for $url"
}

die() {
	printf '[demo] error: %s\n' "$*" >&2
	exit 1
}

start_receiver() {
	local secret="$1"
	local status="$2"

	WEBHOOK_RECEIVER_SECRET="$secret" \
		WEBHOOK_RECEIVER_STATUS="$status" \
		"${DEMO_COMPOSE[@]}" up -d --no-deps --force-recreate --wait webhook-receiver >/dev/null 2>&1
	wait_http "$RECEIVER_URL/healthz" 200
}

pause_worker() {
	docker pause notifyhub-worker >/dev/null
}

unpause_worker() {
	docker unpause notifyhub-worker >/dev/null 2>&1 || true
}

notification_status() {
	curl -fsS "$API_URL/v1/notifications/$1" -H "X-API-Key: $API_KEY" |
		jq -r '.notification.status'
}

wait_status() {
	local id="$1"
	local expected="$2"
	local deadline=$((SECONDS + 60))

	while [ "$SECONDS" -lt "$deadline" ]; do
		local status
		status="$(notification_status "$id" 2>/dev/null || true)"
		[ "$status" = "$expected" ] && return 0
		sleep 0.2
	done
	die "timeout waiting for $expected"
}

create_webhook() {
	curl -fsS -X POST "$API_URL/v1/notifications" \
		-H 'Content-Type: application/json' \
		-H "X-API-Key: $API_KEY" \
		-H "Idempotency-Key: demo-$(date +%s)-$RANDOM" \
		-d "{\"webhook_endpoint_id\":\"$1\",\"data\":{\"demo\":\"$2\"}}" |
		jq -r '.notification.id'
}

on_exit() {
	unpause_worker
}
trap on_exit EXIT

if [ ! -f .env ]; then
	cp .env.example .env
fi
set -a
# shellcheck disable=SC1091
. ./.env
set +a
: "${API_KEY:?API_KEY is required}"

say "starting clean stack"
"${DEMO_COMPOSE[@]}" down --remove-orphans -v >/dev/null 2>&1 || true
"${COMPOSE[@]}" up -d --build --wait >/dev/null
wait_http "$API_URL/readyz" 200

endpoint_response="$(curl -fsS -X POST "$API_URL/v1/webhook-endpoints" \
	-H 'Content-Type: application/json' \
	-H "X-API-Key: $API_KEY" \
	-d '{"url":"http://webhook-receiver:8088/hooks"}')"
endpoint_id="$(jq -er '.endpoint.id' <<<"$endpoint_response")"
secret="$(jq -er '.secret' <<<"$endpoint_response")"

say "1. create: receiver returns 500"
start_receiver "$secret" 500
retry_id="$(create_webhook "$endpoint_id" retry)"
say "notification $retry_id created"
retry_deadline=$((SECONDS + 30))
while [ "$SECONDS" -lt "$retry_deadline" ]; do
	status="$(notification_status "$retry_id" 2>/dev/null || true)"
	[ "$status" = "STATUS_RETRYING" ] && break
	sleep 0.2
done
say "status after first attempt: $(notification_status "$retry_id")"

say "2. retry: switch receiver to 200"
pause_worker
start_receiver "$secret" 200
unpause_worker
wait_status "$retry_id" "STATUS_DELIVERED"
say "delivered: $retry_id"

say "3. DLQ: receiver returns 500 for all 5 attempts"
start_receiver "$secret" 500
dlq_id="$(create_webhook "$endpoint_id" dlq)"
wait_status "$dlq_id" "STATUS_DEAD"
dlq_deadline=$((SECONDS + 30))
while [ "$SECONDS" -lt "$dlq_deadline" ]; do
	dlq_messages="$(docker exec notifyhub-rabbitmq rabbitmqctl -q list_queues name messages |
		awk '$1 == "notify.dlq.webhook" {print $2}')"
	[ "${dlq_messages:-0}" -gt 0 ] && break
	sleep 0.2
done
say "dead: $dlq_id, dlq.webhook=$dlq_messages"

say "4. replay: switch receiver to 200 and return from DLQ"
start_receiver "$secret" 200
DATABASE_URL="$DATABASE_URL" \
	RABBITMQ_URL="$RABBITMQ_URL" \
	RETRY_DELAYS="1s,2s,3s,4s" \
	go run ./cmd/replay \
		--channel webhook \
		--notification "$dlq_id" \
		--limit 1 \
		--reason "demo replay" \
		--yes 2>&1 | tail -n 2
wait_status "$dlq_id" "STATUS_DELIVERED"
say "replayed and delivered: $dlq_id"
say "done"
