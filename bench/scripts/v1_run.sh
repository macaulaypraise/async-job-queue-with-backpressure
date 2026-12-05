#!/usr/bin/env bash
# One v1 noisy-neighbour run: reset state, drive open-loop load with k6,
# wait for the backlog to drain, then record per-client waits.
#
# Usage: bench/scripts/v1_run.sh <scenario-name>   (other knobs via env, see k6 script)
#   bench/scripts/v1_run.sh quiet_only      NOISY_RPM=0
#   bench/scripts/v1_run.sh noisy           NOISY_RPM=120
#
# Must run with the bench override up (make bench-v1-up), never the dev stack.
set -euo pipefail

SCENARIO="${1:?usage: v1_run.sh <scenario-name>}"
DRAIN_TIMEOUT_S="${DRAIN_TIMEOUT_S:-900}"
# Longest allowed gap between consecutive completions. A longer gap means
# the workers stalled (host sleep, WSL2 pause) and the run is invalid.
STALL_MAX_S="${STALL_MAX_S:-30}"
COMPOSE=(docker compose -f docker-compose.yml -f docker-compose.bench.yml)
OUT="bench/results/v1/${SCENARIO}"
PSQL=("${COMPOSE[@]}" exec -T postgres psql -U postgres -d jobqueue -v ON_ERROR_STOP=1)

mkdir -p "$OUT"

echo "==> reset: FLUSHDB redis, TRUNCATE v1_jobs"
# v1 never trims its streams and its watermark reads XLEN, which counts
# acknowledged entries. Without a flush, a run that follows 10k lifetime
# jobs is rejected outright.
"${COMPOSE[@]}" exec -T redis redis-cli FLUSHDB >/dev/null
"${PSQL[@]}" -qc "TRUNCATE v1_jobs" >/dev/null
# Consumer groups are created lazily by enqueue(); restart the worker so it
# re-creates them on the empty Redis instead of logging NOGROUP.
"${COMPOSE[@]}" restart job_worker >/dev/null

echo "==> metadata"
{
  echo "scenario:   ${SCENARIO}"
  echo "date_utc:   $(date -u +%Y-%m-%dT%H:%M:%SZ)"
  echo "git_rev:    $(git rev-parse --short HEAD)  (app code = v1.0.0)"
  echo "host:       $(uname -srm)"
  echo "cpus:       $(nproc)"
  echo "mem_total:  $(awk '/MemTotal/ {printf "%.1f GiB", $2/1048576}' /proc/meminfo)"
  echo "docker:     $(docker version --format '{{.Server.Version}}')"
  echo "redis:      $("${COMPOSE[@]}" exec -T redis redis-server --version | awk '{print $3}')"
  echo "postgres:   $("${PSQL[@]}" -tAc 'SHOW server_version')"
  echo "env:        PRIORITY=${PRIORITY:-critical} DURATION=${DURATION:-180s} QUIET_CLIENTS=${QUIET_CLIENTS:-4} QUIET_RPM=${QUIET_RPM:-12} NOISY_RPM=${NOISY_RPM:-120}"
  echo "api:        uvicorn --workers 4, no reload (docker-compose.bench.yml)"
  echo "workers:    1 container, WORKER_COUNT=2"
} | tee "$OUT/meta.txt"

echo "==> load (k6)"
"${COMPOSE[@]}" --profile bench run --rm \
  -e PRIORITY -e DURATION -e QUIET_CLIENTS -e QUIET_RPM -e NOISY_RPM \
  k6 run /bench/k6/v1_noisy_neighbour.js 2>&1 | tee "$OUT/k6_stdout.txt"

echo "==> waiting for the backlog to drain (timeout ${DRAIN_TIMEOUT_S}s)"
deadline=$(( $(date +%s) + DRAIN_TIMEOUT_S ))
while :; do
  left=$("${PSQL[@]}" -tAc "SELECT count(*) FROM v1_jobs WHERE status <> 'completed'")
  [[ "$left" == "0" ]] && break
  if (( $(date +%s) > deadline )); then
    echo "drain timeout with ${left} jobs not completed: run invalid" | tee -a "$OUT/meta.txt"
    exit 1
  fi
  printf '\r  %s jobs left   ' "$left"; sleep 5
done
echo

echo "==> results"
"${PSQL[@]}" < bench/sql/v1_wait_by_client.sql | tee "$OUT/wait_by_client.txt"

echo "==> validity: longest gap between completions (limit ${STALL_MAX_S}s)"
max_gap=$("${PSQL[@]}" -tAc "
  SELECT coalesce(round(extract(epoch FROM max(gap))::numeric, 1), 0)
  FROM (SELECT updated_at - lag(updated_at) OVER (ORDER BY updated_at) AS gap
        FROM v1_jobs WHERE status = 'completed') t")
echo "max_completion_gap_s: ${max_gap}" | tee -a "$OUT/meta.txt"
if awk -v g="$max_gap" -v m="$STALL_MAX_S" 'BEGIN { exit !(g > m) }'; then
  echo "verdict: INVALID (stall: ${max_gap}s > ${STALL_MAX_S}s), re-run" | tee -a "$OUT/meta.txt"
  exit 1
fi
echo "verdict: valid" | tee -a "$OUT/meta.txt"
