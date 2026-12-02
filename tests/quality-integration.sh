#!/usr/bin/env bash
set -euo pipefail
cd "$(dirname "$0")/.."
mkdir -p target/quality
log=target/quality/unit_tests.log
report=target/quality/integration.json
saved_log=$(mktemp)
saved_report=$(mktemp)
had_log=false
had_report=false
[[ -f "$log" ]] && { cp "$log" "$saved_log"; had_log=true; }
[[ -f "$report" ]] && { cp "$report" "$saved_report"; had_report=true; }
cleanup() {
  $had_log && cp "$saved_log" "$log" || rm -f "$log"
  $had_report && cp "$saved_report" "$report" || rm -f "$report"
  rm -f "$saved_log" "$saved_report"
}
trap cleanup EXIT

run_case() {
  local name=$1 expected=$2
  shift 2
  printf '%s\n' "$@" >"$log"
  if scripts/quality-integration; then actual=0; else actual=$?; fi
  [[ $actual -eq $expected ]] || { echo "$name: expected $expected, got $actual" >&2; exit 1; }
}

run_case postgres_failure 1 \
  '     Running tests/postgres_messaging.rs (target/debug/deps/postgres_messaging)' \
  'test result: FAILED. 0 passed; 1 failed; 0 ignored; 0 measured; 0 filtered out' \
  '     Running tests/rabbitmq_messaging.rs (target/debug/deps/rabbitmq_messaging)' \
  'test result: ok. 1 passed; 0 failed; 0 ignored; 0 measured; 0 filtered out'
run_case rabbitmq_failure 1 \
  '     Running tests/postgres_messaging.rs (target/debug/deps/postgres_messaging)' \
  'test result: ok. 1 passed; 0 failed; 0 ignored; 0 measured; 0 filtered out' \
  '     Running tests/rabbitmq_messaging.rs (target/debug/deps/rabbitmq_messaging)' \
  'test result: FAILED. 0 passed; 1 failed; 0 ignored; 0 measured; 0 filtered out'
run_case both_pass 0 \
  '     Running tests/postgres_messaging.rs (target/debug/deps/postgres_messaging)' \
  'test result: ok. 1 passed; 0 failed; 0 ignored; 0 measured; 0 filtered out' \
  '     Running tests/rabbitmq_messaging.rs (target/debug/deps/rabbitmq_messaging)' \
  'test result: ok. 1 passed; 0 failed; 0 ignored; 0 measured; 0 filtered out'
