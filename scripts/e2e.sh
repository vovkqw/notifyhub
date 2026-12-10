#!/usr/bin/env bash
set -euo pipefail

ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
cd "$ROOT"

API_URL="${API_URL:-http://localhost:8081}"
MAILHOG_URL="${MAILHOG_URL:-http://localhost:8025}"
RECEIVER_URL="${RECEIVER_URL:-http://localhost:8090}"

COMPOSE=(docker compose --env-file .env -f deploy/docker-compose.yml)
E2E_COMPOSE=("${COMPOSE[@]}" -f deploy/docker-compose.e2e.yml)
DEMO_COMPOSE=("${E2E_COMPOSE[@]}" --profile demo)

STEP=0
TMP_DIR=""

log() {
	printf '[e2e] %s\n' "$*"
}

step() {
	STEP=$((STEP + 1))
	printf '\n[e2e] === %d. %s ===\n' "$STEP" "$*"
}

die() {
	printf '[e2e] error: %s\n' "$*" >&2
	return 1
}

require_cmd() {
	command -v "$1" >/dev/null 2>&1 || die "required command not found: $1"
}

wait_http() {
	local url="$1"
	local expected="$2"
	local timeout="${3:-30}"
	local deadline=$((SECONDS + timeout))

	while [ "$SECONDS" -lt "$deadline" ]; do
		local code
		code="$(curl -sS -o /dev/null -w '%{http_code}' "$url" 2>/dev/null || true)"
		if [ "$code" = "$expected" ]; then
			return 0
		fi
		sleep 0.2
	done

	die "timeout waiting for $url to return $expected"
}

api_get() {
	curl -fsS "$API_URL$1" -H "X-API-Key: $API_KEY"
}

create_notification() {
	local key="$1"
	local payload="$2"
	curl -fsS -X POST "$API_URL/v1/notifications" \
		-H "Content-Type: application/json" \
		-H "X-API-Key: $API_KEY" \
		-H "Idempotency-Key: $key" \
		-d "$payload"
}

notification_json() {
	api_get "/v1/notifications/$1"
}

notification_status() {
	notification_json "$1" | jq -r '.notification.status'
}

notification_attempts() {
	notification_json "$1" | jq -r '.notification.attempts | length'
}

wait_notification_status() {
	local id="$1"
	local expected="$2"
	local timeout="${3:-30}"
	local deadline=$((SECONDS + timeout))

	while [ "$SECONDS" -lt "$deadline" ]; do
		local status
		status="$(notification_status "$id" 2>/dev/null || true)"
		if [ "$status" = "$expected" ]; then
			return 0
		fi
		sleep 0.2
	done

	die "timeout waiting for notification $id status $expected"
}

wait_retry_started() {
	local id="$1"
	local timeout="${2:-30}"
	local deadline=$((SECONDS + timeout))

	while [ "$SECONDS" -lt "$deadline" ]; do
		local json status attempts
		json="$(notification_json "$id" 2>/dev/null || true)"
		status="$(jq -r '.notification.status // empty' <<<"$json")"
		attempts="$(jq -r '.notification.attempts | length' <<<"$json")"
		if [ "$status" = "STATUS_RETRYING" ] || [ "$attempts" -ge 1 ]; then
			return 0
		fi
		sleep 0.2
	done

	die "timeout waiting for retry of notification $id"
}

mailhog_has_to() {
	local recipient="$1"

	curl -fsS "$MAILHOG_URL/api/v2/messages?limit=50" | jq -e \
		--arg recipient "$recipient" '
		any(.items[]?;
			([.To[]? | (.Mailbox // "") + "@" + (.Domain // "")] | index($recipient))
		)' >/dev/null
}

mailhog_has() {
	local recipient="$1"
	local subject="$2"
	local body_part="$3"

	curl -fsS "$MAILHOG_URL/api/v2/messages?limit=50" | jq -e \
		--arg recipient "$recipient" \
		--arg subject "$subject" \
		--arg body_part "$body_part" '
		any(.items[]?;
			([.To[]? | (.Mailbox // "") + "@" + (.Domain // "")] | index($recipient))
			and ((.Content.Headers.Subject // []) | any(.[]; . == $subject))
			and ((.Content.Body // "") | contains($body_part))
		)' >/dev/null
}

wait_mailhog() {
	local recipient="$1"
	local subject="$2"
	local body_part="$3"
	local timeout="${4:-30}"
	local deadline=$((SECONDS + timeout))

	while [ "$SECONDS" -lt "$deadline" ]; do
		if mailhog_has "$recipient" "$subject" "$body_part"; then
			return 0
		fi
		sleep 0.2
	done

	die "timeout waiting for MailHog message to $recipient with subject $subject"
}

wait_dlq_message() {
	local timeout="${1:-30}"
	local deadline=$((SECONDS + timeout))

	while [ "$SECONDS" -lt "$deadline" ]; do
		local count
		count="$(docker exec notifyhub-rabbitmq rabbitmqctl -q list_queues name messages |
			awk '$1 == "notify.dlq.webhook" {print $2}')"
		if [ "${count:-0}" -gt 0 ]; then
			return 0
		fi
		sleep 0.2
	done

	die "timeout waiting for notify.dlq.webhook message"
}

wait_mailhog_absent() {
	local recipient="$1"
	local timeout="${2:-15}"
	local deadline=$((SECONDS + timeout))

	while [ "$SECONDS" -lt "$deadline" ]; do
		if mailhog_has_to "$recipient"; then
			die "unexpected MailHog message to $recipient"
		fi
		sleep 0.2
	done

	return 0
}

start_receiver() {
	local secret="$1"
	local status="$2"

	WEBHOOK_RECEIVER_SECRET="$secret" \
		WEBHOOK_RECEIVER_STATUS="$status" \
		"${DEMO_COMPOSE[@]}" up -d --no-deps --force-recreate --wait webhook-receiver >/dev/null
	wait_http "$RECEIVER_URL/healthz" 200 60
}

pause_worker() {
	docker pause notifyhub-worker >/dev/null
}

unpause_worker() {
	docker unpause notifyhub-worker >/dev/null 2>&1 || true
}

signature_for() {
	local secret="$1"
	local timestamp="$2"
	local body="$3"

	printf '%s.%s' "$timestamp" "$body" |
		openssl dgst -sha256 -hmac "$secret" -hex |
		awk '{print $NF}'
}

on_exit() {
	local code=$?

	trap - EXIT
	if [ "$code" -ne 0 ]; then
		printf '\n[e2e] failed with exit code %d; container logs:\n' "$code" >&2
		"${DEMO_COMPOSE[@]}" logs --no-color --tail=300 2>&1 || true
		printf '\n[e2e] container status:\n' >&2
		"${DEMO_COMPOSE[@]}" ps -a 2>&1 || true
		printf '\n[e2e] cleanup:\n' >&2
		"${DEMO_COMPOSE[@]}" down --remove-orphans -v 2>&1 || true
	fi

	if [ -n "$TMP_DIR" ]; then
		rm -rf "$TMP_DIR"
	fi
	exit "$code"
}

trap on_exit EXIT

require_cmd docker
require_cmd curl
require_cmd jq
require_cmd python3
require_cmd openssl
require_cmd go

if [ ! -f .env ]; then
	cp .env.example .env
fi

set -a
# shellcheck disable=SC1091
. ./.env
set +a

: "${API_KEY:?API_KEY is required}"

TMP_DIR="$(mktemp -d)"

step "clean stack"
"${DEMO_COMPOSE[@]}" down --remove-orphans -v >/dev/null 2>&1 || true

step "start clean stack"
"${E2E_COMPOSE[@]}" up -d --build --wait
wait_http "$API_URL/healthz" 200 60
wait_http "$API_URL/readyz" 200 60
wait_http "$MAILHOG_URL/api/v2/messages" 200 30

if command -v grpcurl >/dev/null 2>&1; then
	grpcurl -plaintext localhost:50051 grpc.health.v1.Health/Check |
		grep -q 'SERVING' || die "gRPC health check failed"
else
	log "grpcurl not found; skipping gRPC health check"
fi

curl -fsS -X DELETE "$MAILHOG_URL/api/v1/messages" >/dev/null

step "email: create, deliver and verify in MailHog"
email_recipient="e2e-email-$(date +%s)@example.test"
email_name="E2E Email"
email_key="e2e-email-key-$(date +%s)-$RANDOM"
email_payload="$(jq -cn \
	--arg address "$email_recipient" \
	--arg name "$email_name" \
	'{email:{address:$address},template:"welcome",data:{name:$name}}')"
email_response="$(create_notification "$email_key" "$email_payload")"
email_id="$(jq -er '.notification.id' <<<"$email_response")"
wait_notification_status "$email_id" "STATUS_DELIVERED" 30
wait_mailhog "$email_recipient" "Welcome, $email_name" "Welcome to NotifyHub" 30
log "email delivered to $email_recipient"

step "webhook: create endpoint, deliver and verify HMAC"
endpoint_response="$(curl -fsS -X POST "$API_URL/v1/webhook-endpoints" \
	-H "Content-Type: application/json" \
	-H "X-API-Key: $API_KEY" \
	-d '{"url":"http://webhook-receiver:8088/hooks"}')"
webhook_endpoint_id="$(jq -er '.endpoint.id' <<<"$endpoint_response")"
webhook_secret="$(jq -er '.secret' <<<"$endpoint_response")"

start_receiver "$webhook_secret" 200
webhook_key="e2e-webhook-key-$(date +%s)-$RANDOM"
webhook_payload="$(jq -cn \
	--arg endpoint "$webhook_endpoint_id" \
	'{webhook_endpoint_id:$endpoint,data:{marker:"e2e-webhook"}}')"
webhook_response="$(create_notification "$webhook_key" "$webhook_payload")"
webhook_id="$(jq -er '.notification.id' <<<"$webhook_response")"
wait_notification_status "$webhook_id" "STATUS_DELIVERED" 30

hmac_body='{"e2e":"hmac"}'
hmac_timestamp="$(date +%s)"
hmac_signature="$(signature_for "$webhook_secret" "$hmac_timestamp" "$hmac_body")"
hmac_valid_code="$(curl -sS -o /dev/null -w '%{http_code}' -X POST "$RECEIVER_URL/hooks" \
	-H 'Content-Type: application/json' \
	-H "X-NotifyHub-Timestamp: $hmac_timestamp" \
	-H "X-NotifyHub-Signature: v1=$hmac_signature" \
	-H "X-NotifyHub-Delivery: e2e-hmac-valid-$(date +%s)-$RANDOM" \
	--data-binary "$hmac_body")"
[ "$hmac_valid_code" = "200" ] || die "valid HMAC request returned $hmac_valid_code"

hmac_tampered_code="$(curl -sS -o /dev/null -w '%{http_code}' -X POST "$RECEIVER_URL/hooks" \
	-H 'Content-Type: application/json' \
	-H "X-NotifyHub-Timestamp: $hmac_timestamp" \
	-H "X-NotifyHub-Signature: v1=$hmac_signature" \
	-H "X-NotifyHub-Delivery: e2e-hmac-tampered-$(date +%s)-$RANDOM" \
	--data-binary '{"e2e":"tampered"}')"
[ "$hmac_tampered_code" = "400" ] || die "tampered HMAC request returned $hmac_tampered_code, want 400"
log "webhook delivered; signature accepted, tampered request rejected"

step "retry: 500 then receiver switches to 200"
start_receiver "$webhook_secret" 500
retry_key="e2e-retry-key-$(date +%s)-$RANDOM"
retry_response="$(create_notification "$retry_key" "$webhook_payload")"
retry_id="$(jq -er '.notification.id' <<<"$retry_response")"
wait_retry_started "$retry_id" 30

# Не даём worker'у тратить retry, пока receiver пересоздаётся: DNS-имя
# webhook-receiver на это время исчезает, и сетевые ошибки съедают попытки.
pause_worker
start_receiver "$webhook_secret" 200
unpause_worker
wait_notification_status "$retry_id" "STATUS_DELIVERED" 60
retry_attempts="$(notification_attempts "$retry_id")"
[ "$retry_attempts" -ge 2 ] || die "retry attempts = $retry_attempts, want at least 2"
log "retry delivered after $retry_attempts attempts"

step "DLQ: five failures, dead status and replay to delivered"
start_receiver "$webhook_secret" 500
dlq_key="e2e-dlq-key-$(date +%s)-$RANDOM"
dlq_response="$(create_notification "$dlq_key" "$webhook_payload")"
dlq_id="$(jq -er '.notification.id' <<<"$dlq_response")"
wait_notification_status "$dlq_id" "STATUS_DEAD" 90
wait_dlq_message 30

start_receiver "$webhook_secret" 200
DATABASE_URL="$DATABASE_URL" \
	RABBITMQ_URL="$RABBITMQ_URL" \
	RETRY_DELAYS="1s,2s,3s,4s" \
	go run ./cmd/replay \
		--channel webhook \
		--notification "$dlq_id" \
		--limit 1 \
		--reason "e2e DLQ replay" \
		--yes
wait_notification_status "$dlq_id" "STATUS_DELIVERED" 60
log "DLQ replayed to delivered"

step "cancel: scheduled notification is not sent"
cancel_recipient="e2e-cancel-$(date +%s)@example.test"
scheduled_at="$(python3 -c 'import datetime; print((datetime.datetime.now(datetime.timezone.utc)+datetime.timedelta(seconds=12)).strftime("%Y-%m-%dT%H:%M:%S.%fZ"))')"
cancel_key="e2e-cancel-key-$(date +%s)-$RANDOM"
cancel_payload="$(jq -cn \
	--arg address "$cancel_recipient" \
	--arg scheduled "$scheduled_at" \
	'{email:{address:$address},template:"welcome",data:{name:"E2E Cancel"},scheduled_at:$scheduled}')"
cancel_response="$(create_notification "$cancel_key" "$cancel_payload")"
cancel_id="$(jq -er '.notification.id' <<<"$cancel_response")"
wait_notification_status "$cancel_id" "STATUS_SCHEDULED" 10
curl -fsS -X POST "$API_URL/v1/notifications/$cancel_id/cancel" \
	-H "X-API-Key: $API_KEY" >/dev/null
wait_notification_status "$cancel_id" "STATUS_CANCELED" 10
wait_mailhog_absent "$cancel_recipient" 15
log "cancelled notification was not sent"

step "idempotency: same key returns same ID, different body conflicts"
idem_key="e2e-idem-key-$(date +%s)-$RANDOM"
idem_payload="$(jq -cn \
	--arg address "e2e-idem-$(date +%s)@example.test" \
	'{email:{address:$address},template:"welcome",data:{name:"E2E Idem One"}}')"
idem_first="$(create_notification "$idem_key" "$idem_payload")"
idem_first_id="$(jq -er '.notification.id' <<<"$idem_first")"
idem_second="$(create_notification "$idem_key" "$idem_payload")"
idem_second_id="$(jq -er '.notification.id' <<<"$idem_second")"
[ "$idem_first_id" = "$idem_second_id" ] || die "idempotent repeat returned different IDs"

idem_conflict_payload="$(jq -cn \
	--arg address "e2e-idem-conflict-$(date +%s)@example.test" \
	'{email:{address:$address},template:"welcome",data:{name:"E2E Idem Two"}}')"
idem_conflict_code="$(curl -sS -o "$TMP_DIR/idem-conflict.json" -w '%{http_code}' \
	-X POST "$API_URL/v1/notifications" \
	-H "Content-Type: application/json" \
	-H "X-API-Key: $API_KEY" \
	-H "Idempotency-Key: $idem_key" \
	-d "$idem_conflict_payload")"
[ "$idem_conflict_code" = "409" ] || die "idempotency conflict returned $idem_conflict_code, want 409"
jq -e '.reason == "IDEMPOTENCY_CONFLICT"' "$TMP_DIR/idem-conflict.json" >/dev/null ||
	die "idempotency conflict response has unexpected reason"

idem_count="$(docker exec notifyhub-postgres psql -U notifyhub -d notifyhub -Atc \
	"SELECT count(*) FROM notifications WHERE id = '$idem_first_id';")"
[ "$idem_count" = "1" ] || die "idempotency created $idem_count notifications, want 1"
log "idempotency returned one notification and rejected the changed payload"

step "success"
log "all e2e scenarios passed"
