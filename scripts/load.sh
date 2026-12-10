#!/usr/bin/env bash
set -euo pipefail

ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
cd "$ROOT"

MODE="${1:-all}"
GHZ="${GHZ:-ghz}"
API_URL="${API_URL:-http://localhost:8081}"
GHZ_CONFIG="${GHZ_CONFIG:-bench/ghz.json}"
RECEIVER_URL="${RECEIVER_URL:-http://localhost:8090}"

COMPOSE=(docker compose --env-file .env -f deploy/docker-compose.yml)
BENCH_COMPOSE=("${COMPOSE[@]}" -f deploy/docker-compose.bench.yml)
DEMO_COMPOSE=("${BENCH_COMPOSE[@]}" --profile demo)

log() {
	printf '[load] %s\n' "$*"
}

die() {
	printf '[load] error: %s\n' "$*" >&2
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

psql_db() {
	docker exec -i notifyhub-postgres psql -U notifyhub -d notifyhub -v ON_ERROR_STOP=1 "$@"
}

clean_runtime() {
	psql_db -c "TRUNCATE notifications, notification_attempts, outbox, replay_audit, idempotency_keys RESTART IDENTITY CASCADE;" >/dev/null
	purge_queues
}

clean_all() {
	psql_db -c "TRUNCATE notifications, notification_attempts, outbox, replay_audit, idempotency_keys, webhook_endpoints RESTART IDENTITY CASCADE;" >/dev/null
	purge_queues
}

purge_queues() {
	local queue
	while IFS= read -r queue; do
		[ -n "$queue" ] || continue
		docker exec notifyhub-rabbitmq rabbitmqctl -q purge_queue "$queue" >/dev/null
	done < <(docker exec notifyhub-rabbitmq rabbitmqctl -q list_queues name |
		awk '/^notify\./ {print $1}')
}

ensure_stack() {
	BENCH_WORKER_CONCURRENCY="${BENCH_WORKER_CONCURRENCY:-8}" \
		"${BENCH_COMPOSE[@]}" up -d --build --wait
	wait_http "$API_URL/healthz" 200 60
	wait_http "$API_URL/readyz" 200 60
}

create_endpoint_pair() {
	local response
	response="$(curl -fsS -X POST "$API_URL/v1/webhook-endpoints" \
		-H "Content-Type: application/json" \
		-H "X-API-Key: $API_KEY" \
		-d '{"url":"http://webhook-receiver:8088/hooks"}')"
	jq -er '.endpoint.id' <<<"$response"
	jq -er '.secret' <<<"$response"
}

start_receiver() {
	local secret="$1"
	local delay="$2"

	WEBHOOK_RECEIVER_SECRET="$secret" \
		WEBHOOK_RECEIVER_STATUS=200 \
		BENCH_RECEIVER_DELAY="$delay" \
		"${DEMO_COMPOSE[@]}" up -d --no-deps --force-recreate --wait webhook-receiver >/dev/null
	wait_http "$RECEIVER_URL/healthz" 200 60
}

restart_worker() {
	local concurrency="$1"

	BENCH_WORKER_CONCURRENCY="$concurrency" \
		"${BENCH_COMPOSE[@]}" up -d --no-deps --force-recreate --wait worker >/dev/null
	wait_http "http://localhost:9193/healthz" 200 30
	wait_consumers "$concurrency"
}

wait_consumers() {
	local want="$1"
	local deadline=$((SECONDS + 30))

	while [ "$SECONDS" -lt "$deadline" ]; do
		local got
		got="$(docker exec notifyhub-rabbitmq rabbitmqctl -q list_queues name consumers |
			awk '$1 == "notify.delivery.webhook" {print $2}')"
		if [ "${got:-0}" -ge "$want" ]; then
			return 0
		fi
		sleep 0.2
	done

	die "timeout waiting for $want webhook consumers"
}

stop_worker() {
	"${BENCH_COMPOSE[@]}" stop worker >/dev/null
}

pause_worker() {
	docker pause notifyhub-worker >/dev/null
}

unpause_worker() {
	docker unpause notifyhub-worker >/dev/null 2>&1 || true
}

seed_webhook() {
	local endpoint="$1"
	local count="$2"

	docker exec -i notifyhub-postgres psql -U notifyhub -d notifyhub -v ON_ERROR_STOP=1 >/dev/null <<SQL
CREATE TEMP TABLE bench_ids AS
SELECT gen_random_uuid() AS notification_id, gen_random_uuid() AS message_id
FROM generate_series(1, $count);

INSERT INTO notifications (id, channel, webhook_endpoint_id, payload, status, scheduled_at)
SELECT notification_id, 'webhook', '$endpoint'::uuid, '{}'::jsonb, 'pending', now()
FROM bench_ids;

INSERT INTO outbox (message_id, aggregate_type, aggregate_id, event_type, payload, available_at)
SELECT
    message_id,
    'notification',
    notification_id,
    'delivery',
    jsonb_build_object(
        'v', 1,
        'message_id', message_id,
        'notification_id', notification_id,
        'channel', 'webhook',
        'attempt', 1
    ),
    now()
FROM bench_ids;
SQL
}

delivered_count() {
	local endpoint="$1"
	psql_db -Atc "SELECT count(*) FROM notifications WHERE webhook_endpoint_id = '$endpoint'::uuid AND status = 'delivered';"
}

worker_attempt_window() {
	local endpoint="$1"
	psql_db -Atc "SELECT count(*), COALESCE(EXTRACT(EPOCH FROM max(a.finished_at) - min(a.started_at)) * 1000, 0)
FROM notification_attempts a
JOIN notifications n ON n.id = a.notification_id
WHERE n.webhook_endpoint_id = '$endpoint'::uuid;"
}

published_outbox_count() {
	psql_db -Atc "SELECT count(*) FROM outbox WHERE published_at IS NOT NULL;"
}

queue_counts() {
	local line
	line="$(docker exec notifyhub-rabbitmq rabbitmqctl -q list_queues name messages messages_unacknowledged |
		awk '$1 == "notify.delivery.webhook" {print $2, $3}')"
	printf '%s\n' "${line:-0 0}"
}

dlq_count() {
	docker exec notifyhub-rabbitmq rabbitmqctl -q list_queues name messages |
		awk '$1 == "notify.dlq.webhook" {print $2}' | tail -1
}

wait_delivered() {
	local endpoint="$1"
	local want="$2"
	local timeout="$3"
	local deadline=$((SECONDS + timeout))

	while [ "$SECONDS" -lt "$deadline" ]; do
		local got
		got="$(delivered_count "$endpoint")"
		if [ "${got:-0}" -ge "$want" ]; then
			return 0
		fi
		sleep 0.2
	done

	die "timeout waiting for $want delivered webhook notifications"
}

wait_outbox_published() {
	local want="$1"
	local timeout="$2"
	local deadline=$((SECONDS + timeout))

	while [ "$SECONDS" -lt "$deadline" ]; do
		local got
		got="$(published_outbox_count)"
		if [ "${got:-0}" -ge "$want" ]; then
			return 0
		fi
		sleep 0.2
	done

	die "timeout waiting for $want published outbox rows"
}

wait_queue_ready() {
	local want="$1"
	local timeout="$2"
	local deadline=$((SECONDS + timeout))

	while [ "$SECONDS" -lt "$deadline" ]; do
		local read ready unacked
		read ready unacked <<<"$(queue_counts)"
		if [ "${ready:-0}" -ge "$want" ]; then
			return 0
		fi
		sleep 0.2
	done

	die "timeout waiting for $want ready webhook messages"
}

now_ms() {
	python3 -c 'import time; print(int(time.time() * 1000))'
}

run_ghz() {
	local rps="$1"
	local duration="$2"
	local data="$3"
	local output="$4"

	[ -x "$GHZ" ] || command -v "$GHZ" >/dev/null 2>&1 ||
		die "ghz not found: $GHZ (go install github.com/bojand/ghz/cmd/ghz@v0.121.0)"

	# idempotency_key и адрес содержат {{.RequestNumber}}/{{newUUID}},
	# поэтому ghz генерирует уникальные данные на каждый запрос.
	"$GHZ" --config "$GHZ_CONFIG" \
		--data "$data" \
		--metadata "{\"x-api-key\":\"$API_KEY\"}" \
		--rps "$rps" \
		--duration "$duration" \
		--format summary \
		--output "$output"
}

measure_create() {
	ensure_stack
	local scheduled data
	scheduled="$(python3 -c 'import datetime; print((datetime.datetime.now(datetime.timezone.utc)+datetime.timedelta(hours=1)).strftime("%Y-%m-%dT%H:%M:%SZ"))')"
	data="$(printf '{"idempotency_key":"bench-{{.RequestNumber}}-{{newUUID}}","email":{"address":"bench-{{.RequestNumber}}@example.test"},"template":"welcome","data":{"name":"Load {{.RequestNumber}}"},"scheduled_at":"%s"}' "$scheduled")"

	log "create 100 rps, 2m"
	clean_runtime
	run_ghz 100 2m "$data" bench/ghz-100.txt
	log "create 200 rps, 2m"
	clean_runtime
	run_ghz 200 2m "$data" bench/ghz-200.txt
	clean_runtime
}

measure_outbox() {
	ensure_stack
	stop_worker
	clean_all
	local endpoint secret
	{ read -r endpoint; read -r secret; } < <(create_endpoint_pair)
	seed_webhook "$endpoint" 10000

	local start
	start="$(now_ms)"
	wait_outbox_published 10000 300
	wait_queue_ready 10000 30
	local end
	end="$(now_ms)"
	local read ready unacked
	read ready unacked <<<"$(queue_counts)"

	cat >bench/outbox.txt <<EOF
count=10000
elapsed_ms=$((end - start))
queue_ready=${ready:-0}
queue_unacked=${unacked:-0}
outbox_batch_size=100
outbox_poll_interval=100ms
EOF

	purge_queues
	clean_runtime
	restart_worker 8
}

measure_worker() {
	ensure_stack
	stop_worker
	clean_all
	local endpoint secret
	{ read -r endpoint; read -r secret; } < <(create_endpoint_pair)
	start_receiver "$secret" 10ms
	: >bench/worker-concurrency.txt

	for concurrency in 8 16 32; do
		restart_worker "$concurrency"
		pause_worker
		clean_runtime
		seed_webhook "$endpoint" 1000
		wait_queue_ready 1000 300
		local start
		start="$(now_ms)"
		unpause_worker
		wait_delivered "$endpoint" 1000 60
		local end
		end="$(now_ms)"
		local elapsed=$((end - start))
		local attempts window_ms throughput
		IFS='|' read -r attempts window_ms <<<"$(worker_attempt_window "$endpoint")"
		if [ "${window_ms%.*}" -gt 0 ] 2>/dev/null; then
			elapsed="${window_ms%.*}"
		fi
		throughput="$(awk -v count="$attempts" -v ms="$elapsed" 'BEGIN { if (ms > 0) printf "%.2f", count * 1000 / ms; else print "0" }')"
		printf 'concurrency=%s count=%s elapsed_ms=%s throughput_per_s=%s receiver_delay=10ms\n' \
			"$concurrency" "$attempts" "$elapsed" "$throughput" >>bench/worker-concurrency.txt
	done

	printf 'dlq=%s\n' "$(dlq_count)" >>bench/worker-concurrency.txt
	clean_runtime
	restart_worker 8
}

measure_backpressure() {
	ensure_stack
	stop_worker
	clean_all
	local endpoint secret
	{ read -r endpoint; read -r secret; } < <(create_endpoint_pair)
	start_receiver "$secret" 200ms
	restart_worker 8
	seed_webhook "$endpoint" 1000

	local start max_ready max_unacked
	start="$(now_ms)"
	max_ready=0
	max_unacked=0
	local deadline=$((SECONDS + 120))
	while [ "$SECONDS" -lt "$deadline" ]; do
		local got
		got="$(delivered_count "$endpoint")"
		[ "${got:-0}" -ge 1000 ] && break
		local read ready unacked
		read ready unacked <<<"$(queue_counts)"
		[ "${ready:-0}" -gt "$max_ready" ] && max_ready="$ready"
		[ "${unacked:-0}" -gt "$max_unacked" ] && max_unacked="$unacked"
		sleep 0.2
	done
	[ "$SECONDS" -lt "$deadline" ] || die "backpressure timeout"
	local end
	end="$(now_ms)"
	local total
	total="$(delivered_count "$endpoint")"
	{
		printf 'count=1000\nreceiver_delay=200ms\nworker_concurrency=8\n'
		printf 'elapsed_ms=%s\nmax_queue_ready=%s\nmax_queue_unacked=%s\ndelivered=%s\ndlq=%s\n' \
			"$((end - start))" "$max_ready" "$max_unacked" "$total" "$(dlq_count)"
	} >bench/backpressure.txt
	clean_runtime
	restart_worker 8
}

measure_soak() {
	ensure_stack
	stop_worker
	clean_all
	local endpoint secret
	{ read -r endpoint; read -r secret; } < <(create_endpoint_pair)
	start_receiver "$secret" 10ms
	restart_worker 8
	local soak_data
	soak_data="$(printf '{"idempotency_key":"soak-{{.RequestNumber}}-{{newUUID}}","webhook_endpoint_id":"%s","data":{"name":"Load {{.RequestNumber}}"}}' "$endpoint")"

	local before
	before="$(docker stats --no-stream --format '{{.Name}} {{.MemUsage}}' |
		grep -E 'notifyhub-(api|outbox|worker)' | tr '\n' ' ')"

	local start
	start="$(now_ms)"
	run_ghz 100 10m "$soak_data" bench/ghz-soak.txt
	local read queue_after_create_ready queue_after_create_unacked
	read queue_after_create_ready queue_after_create_unacked <<<"$(queue_counts)"
	wait_delivered "$endpoint" 60000 600
	local end
	end="$(now_ms)"
	local delivered
	delivered="$(delivered_count "$endpoint")"
	local read ready unacked
	read ready unacked <<<"$(queue_counts)"
	local after
	after="$(docker stats --no-stream --format '{{.Name}} {{.MemUsage}}' |
		grep -E 'notifyhub-(api|outbox|worker)' | tr '\n' ' ')"

	{
		printf 'count=60000\nrps=100\nduration=10m\nelapsed_ms=%s\n' "$(((end - start)))"
		printf 'delivered=%s\nqueue_after_create_ready=%s\nqueue_after_create_unacked=%s\nqueue_ready=%s\nqueue_unacked=%s\ndlq=%s\n' \
			"${delivered:-0}" "${queue_after_create_ready:-0}" "${queue_after_create_unacked:-0}" \
			"${ready:-0}" "${unacked:-0}" "$(dlq_count)"
		printf 'mem_before=%s\nmem_after=%s\n' "$before" "$after"
	} >bench/soak.txt
	clean_runtime
	restart_worker 8
}

main() {
	trap unpause_worker EXIT
	require_cmd docker
	require_cmd curl
	require_cmd jq
	require_cmd python3

	if [ ! -f .env ]; then
		cp .env.example .env
	fi
	set -a
	# shellcheck disable=SC1091
	. ./.env
	set +a
	: "${API_KEY:?API_KEY is required}"

	case "$MODE" in
	create) measure_create ;;
	outbox) measure_outbox ;;
	worker) measure_worker ;;
	backpressure) measure_backpressure ;;
	soak) measure_soak ;;
	all)
		measure_create
		measure_outbox
		measure_worker
		measure_backpressure
		measure_soak
		;;
	*)
		die "usage: $0 [create|outbox|worker|backpressure|soak|all]"
		;;
	esac
}

main
