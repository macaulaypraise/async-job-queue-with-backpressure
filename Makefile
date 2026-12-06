.PHONY: seed spikes dev chaos-up down logs shell check-infra test ci load-test migrate bench-v1-up bench-v1 bench-v1-classes

# Profiles: core services always run; obs = prometheus, grafana, jaeger;
# chaos = toxiproxy; bench = k6; load = locust.
dev:  ## Core services + observability
	TRACING_ENABLED=true docker compose --profile obs up -d --build

chaos-up:  ## dev plus toxiproxy
	TRACING_ENABLED=true docker compose --profile obs --profile chaos up -d --build

down:  ## Stop everything, every profile included
	docker compose --profile obs --profile chaos --profile bench --profile load down

logs:
	docker compose logs -f

shell:
	docker compose exec app bash

seed:  ## Create the five demo tenants and print their API keys (once)
	docker compose exec app /opt/venv/bin/python -m app.scripts.seed_tenants

spikes:  ## Prove the Redis stream behaviours the lease protocol needs (docs/spikes.md)
	uv run python spikes/redis_streams.py

check-infra:  ## Stage 2 gate: services up, Redis >= 8.8 with AOF, Postgres 18, endpoints answer
	@scripts/check_infra.sh

test:
	uv run pytest tests/ -v

ci:  ## Run the same checks as GitHub Actions CI (local verification)
	uv run ruff check .
	uv run mypy app/ mock_provider/ --ignore-missing-imports --no-strict-optional
	uv run pytest tests/ -v


load-test:  ## Start Locust load test UI (navigate to http://localhost:8089)
	docker compose --profile load up locust


migrate:  ## Run database migrations (run after make dev if tables are missing)
	docker compose exec app alembic upgrade head

# ── Benchmarks (v1 baseline) ────────────────────────────────────────────────
BENCH_COMPOSE = docker compose -f docker-compose.yml -f docker-compose.bench.yml

bench-v1-up:  ## Start the stack with the bench override (4 API procs, no reload)
	$(BENCH_COMPOSE) --profile obs up -d --build

bench-v1: bench-v1-up  ## v1 noisy-neighbour baseline: quiet clients alone, then with client A
	NOISY_RPM=0   bench/scripts/v1_run.sh quiet_only
	NOISY_RPM=120 bench/scripts/v1_run.sh noisy

# normal-only completes ~0.1 jobs/s with random 2 s blocks, so 30 s gaps between
# completions happen there; STALL_MAX_S=120 still catches a real stall.
bench-v1-classes: bench-v1-up  ## v1 saturated drain rate, one class at a time (work-conservation check)
	PRIORITY=critical QUIET_CLIENTS=0 NOISY_RPM=120 DURATION=60s bench/scripts/v1_run.sh drain_critical
	PRIORITY=normal   QUIET_CLIENTS=0 NOISY_RPM=30  DURATION=60s STALL_MAX_S=120 bench/scripts/v1_run.sh drain_normal
