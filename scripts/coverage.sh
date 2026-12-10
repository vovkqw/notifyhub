#!/usr/bin/env bash
set -euo pipefail

cd "$(dirname "$0")/.."

overall_file="${COVERAGE_FILE:-coverage.out}"
domain_file="$(mktemp -t notifyhub-domain-coverage.XXXXXX)"
trap 'rm -f "$domain_file"' EXIT

overall_packages="$(go list ./... | grep -vE '/(cmd|gen|store|tools)(/|$)' | grep -v '/migrations$')"
domain_packages="./internal/notification ./internal/worker ./internal/webhook ./internal/secretbox ./internal/template"

domain_threshold="${DOMAIN_THRESHOLD:-80}"
overall_threshold="${OVERALL_THRESHOLD:-65}"

coverage_percent() {
	go tool cover -func="$1" | awk '/^total:/ {gsub(/%/, "", $NF); print $NF}'
}

check_threshold() {
	local name="$1"
	local got="$2"
	local want="$3"

	if ! awk -v got="$got" -v want="$want" 'BEGIN { exit !(got + 0 >= want + 0) }'; then
		echo "error: ${name} coverage ${got}% is below ${want}%" >&2
		exit 1
	fi
}

echo "== overall =="
# Команды, сгенерированный код и адаптер PostgreSQL исключены из overall:
# у них нет быстрых unit-тестов, а coverage домена считается отдельно.
go test -race -count=1 -coverprofile="$overall_file" $overall_packages
overall="$(coverage_percent "$overall_file")"

echo
echo "== domain =="
go test -race -count=1 -coverprofile="$domain_file" $domain_packages
domain="$(coverage_percent "$domain_file")"

echo
check_threshold "domain" "$domain" "$domain_threshold"
check_threshold "overall" "$overall" "$overall_threshold"

echo "domain coverage:  ${domain}% (threshold ${domain_threshold}%)"
echo "overall coverage: ${overall}% (threshold ${overall_threshold}%)"
echo "profile:          ${overall_file}"
