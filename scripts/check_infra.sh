#!/usr/bin/env bash
# Stage 2 gate: every service the v2 design needs is up, Redis is new enough
# and durable, Postgres is on the expected major, and the observability and
# chaos endpoints answer.
#
#   make dev && make check-infra          # core + obs (chaos is skipped)
#   make chaos-up && make check-infra     # also checks toxiproxy
#
# Host ports follow the same HOST_*_PORT variables as docker-compose.yml.
set -uo pipefail

REDIS_MIN_VERSION="8.8.0"    # XACKDEL 8.2, XREADGROUP CLAIM 8.4, XNACK 8.8
PG_MIN_VERSION_NUM=180000    # Postgres 18

COMPOSE=(docker compose)

# Read HOST_*_PORT from .env as docker compose does; the shell wins if set.
if [[ -f .env ]]; then
  while IFS='=' read -r key value; do
    [[ -z "${!key:-}" ]] && export "$key=$value"
  done < <(grep -E '^HOST_[A-Z_]+_PORT=[0-9]+$' .env)
fi

failures=0
pass() { printf '  ok    %-22s %s\n' "$1" "${2:-}"; }
fail() { printf '  FAIL  %-22s %s\n' "$1" "${2:-}"; failures=$((failures + 1)); }
skip() { printf '  skip  %-22s %s\n' "$1" "${2:-}"; }

running_services=$("${COMPOSE[@]}" ps --status running --services 2>/dev/null)
is_running() { grep -qx "$1" <<<"$running_services"; }
in_container() { "${COMPOSE[@]}" exec -T "$@" 2>&1 | tr -d '\r'; }
http_ok() { curl -fsS -o /dev/null --max-time 3 "$1" 2>/dev/null; }
# version_ge A B: true if version A >= version B
version_ge() { [[ "$(printf '%s\n%s\n' "$1" "$2" | sort -V | head -n1)" == "$2" ]]; }

echo "Core services"
for svc in redis postgres app job_worker reaper relay dispatcher promoter reconciler mock-provider; do
  if is_running "$svc"; then pass "$svc" "running"; else fail "$svc" "not running (make dev)"; fi
done

echo "Redis"
if is_running redis; then
  pong=$(in_container redis redis-cli PING)
  [[ "$pong" == "PONG" ]] && pass "ping" "PONG" || fail "ping" "$pong"

  version=$(in_container redis redis-cli INFO server | awk -F: '/^redis_version:/ {print $2}')
  if [[ -n "$version" ]] && version_ge "$version" "$REDIS_MIN_VERSION"; then
    pass "version" "$version (need >= $REDIS_MIN_VERSION)"
  else
    fail "version" "${version:-unknown} (need >= $REDIS_MIN_VERSION for XACKDEL, CLAIM, XNACK)"
  fi

  aof=$(in_container redis redis-cli CONFIG GET appendonly | tail -n1)
  fsync=$(in_container redis redis-cli CONFIG GET appendfsync | tail -n1)
  if [[ "$aof" == "yes" && "$fsync" == "everysec" ]]; then
    pass "durability" "appendonly=$aof appendfsync=$fsync"
  else
    fail "durability" "appendonly=$aof appendfsync=$fsync (need yes / everysec)"
  fi
else
  skip "redis checks" "redis is not running"
fi

echo "Postgres"
if is_running postgres; then
  psql_q() { in_container postgres psql -U postgres -d jobqueue -tAc "$1"; }
  one=$(psql_q "SELECT 1")
  [[ "$one" == "1" ]] && pass "SELECT 1" "1" || fail "SELECT 1" "$one"

  num=$(psql_q "SHOW server_version_num")
  human=$(psql_q "SHOW server_version")
  if [[ "$num" =~ ^[0-9]+$ ]] && (( num >= PG_MIN_VERSION_NUM )); then
    pass "version" "$human"
  else
    fail "version" "${human:-unknown} (need major >= $((PG_MIN_VERSION_NUM / 10000)))"
  fi
else
  skip "postgres checks" "postgres is not running"
fi

echo "HTTP endpoints"
check_http() {  # name, service, url
  if ! is_running "$2"; then fail "$1" "$2 not running"; return; fi
  if http_ok "$3"; then pass "$1" "$3"; else fail "$1" "$3 did not answer 2xx"; fi
}
check_http "api /health"         app            "http://localhost:${HOST_API_PORT:-8000}/health"
check_http "mock-provider"       mock-provider  "http://localhost:${HOST_MOCK_PROVIDER_PORT:-8100}/healthz"
check_http "prometheus"          prometheus     "http://localhost:${HOST_PROMETHEUS_PORT:-9090}/-/ready"
check_http "grafana"             grafana        "http://localhost:${HOST_GRAFANA_PORT:-3000}/api/health"
check_http "jaeger ui"           jaeger         "http://localhost:${HOST_JAEGER_PORT:-16686}/"

if is_running prometheus; then
  targets=$(curl -fsS --max-time 3 "http://localhost:${HOST_PROMETHEUS_PORT:-9090}/api/v1/targets" 2>/dev/null)
  if grep -q '"health":"up"' <<<"$targets"; then
    pass "prometheus scrape" "app target up"
  else
    fail "prometheus scrape" "no target up yet (first scrape is up to 15 s after start)"
  fi
fi

echo "Chaos (profile: chaos)"
if is_running toxiproxy; then
  proxies=$(curl -fsS --max-time 3 "http://localhost:${HOST_TOXIPROXY_PORT:-8474}/proxies" 2>/dev/null)
  if grep -q '"redis"' <<<"$proxies" && grep -q '"postgres"' <<<"$proxies"; then
    pass "toxiproxy" "proxies: redis, postgres"
  else
    fail "toxiproxy" "API down or proxies missing: ${proxies:-no answer}"
  fi
else
  skip "toxiproxy" "not running (make chaos-up to include it)"
fi

echo
if (( failures > 0 )); then
  echo "check-infra: $failures check(s) failed"
  exit 1
fi
echo "check-infra: all checks passed"
