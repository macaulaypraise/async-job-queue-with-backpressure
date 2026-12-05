# v1 baseline (tag `v1.0.0`)

Open-loop re-measurement of v1. It replaces the README's Locust numbers, which came from a single `uvicorn --reload` process and a closed-loop tool.

## Reproduce

```bash
make bench-v1            # quiet_only, then noisy
make bench-v1-classes    # saturated drain rate: critical-only, then normal-only
```

Each run writes `meta.txt` (date, git rev, host, versions, knobs), `k6_stdout.txt` and `wait_by_client.txt` into its own folder.

## Method

- **Load:** k6 `constant-arrival-rate`, one scenario per client, so the arrival rate stays fixed when the server slows down.
- **Clients:** v1 has no tenants. A `client` key in the job payload stands in for one. Client A is the noisy one; B–E are quiet.
- **One class:** every client submits at `critical`. v1 has no tenant dimension, so a mixed-class run would measure the class lottery, not the neighbour.
- **Wait:** `heartbeat_at - created_at` from Postgres. v1 has no `started_at`; see the comment in `bench/sql/v1_wait_by_client.sql` for why `heartbeat_at` is the start time for these 0.1 s jobs.
- **Validity:** a run is not reported if any submission was rejected (k6 threshold), if it does not drain within the timeout, or if the longest gap between consecutive completions exceeds `STALL_MAX_S` (30 s; 120 s for `drain_normal`, whose normal gaps are long). The script writes the gap and a verdict to `meta.txt`.
- **Reset:** Redis `FLUSHDB` and `TRUNCATE jobs` before every run (see v1 flaw 5).
- **Stack:** API with 4 uvicorn processes, no reload; one worker container with `WORKER_COUNT=2`.

## v1 flaws this baseline exposes

1. **Workers idle while work is waiting.** Each read picks one stream at random and blocks 2 s on it, even when it is empty and another stream has work. Drain rate depends on which classes happen to hold work.
2. **Retry backoff runs inside the worker** (up to 60 s), so that worker does nothing else meanwhile.
3. **A job waiting for retry is marked `FAILED`.**
4. **The production image runs `--reload`.**
5. **Backpressure counts every job ever submitted.** The watermark uses XLEN, the streams are never trimmed, and XLEN includes acknowledged entries. After 10,000 lifetime submissions the API returns 503 forever, even with an empty queue, until Redis is flushed. Reproduced by setting `HIGH_WATERMARK=600` with 670 processed jobs and 0 pending: every submit returned 503.

## Results

Measured on Linux WSL2 (3 vCPUs, 3.8 GiB RAM, Docker 29.8.2, Redis 7.4.6, Postgres 15.14), zero rejected submissions and zero dropped k6 iterations.

| Run | Quiet p50 | Quiet p99 | A p99 | Drain jobs/s |
| --- | --- | --- | --- | --- |
| quiet_only | 1.52 s | 8.42 s | — | 0.79 *(arrival-limited)* |
| noisy | 105.09 s | 223.10 s | 216.81 s | 1.26 |
| drain_critical | — | — | — | 1.28 |
| drain_normal | — | — | — | 0.10 |

**Phase 0 gate:** Over a 180 s open-loop run on `critical`, adding noisy client A (120 jobs/min) alongside four quiet clients (12 jobs/min each; 2.83 jobs/s arrival vs. 1.26 jobs/s drain) slowed quiet clients' pooled **p99 wait by 26.5×** (8.42 s → 223.10 s) and **p50 wait by 69.1×** (1.52 s → 105.09 s). Single-class `normal` drain collapses to **0.10 jobs/s** (12.8× slower than `critical`-only) with no competing higher-priority work.

**Discarded run.** The first `noisy` run (started 14:45:08Z) was rejected: the worker logged no completions and no errors from 14:50:24Z to 14:53:08Z (164 s), and its drain rate (0.87 jobs/s) disagreed with `drain_critical` (1.28). Attributed to a host/WSL2 stall. Re-run at 15:19:55Z; the re-run is the one reported (1.26 jobs/s). The stall rule above was added after this run, so the rejection is now automatic.

**Test coverage at `v1.0.0`** (47 tests, Python 3.14): 75% overall, 88% for `app/services/` (233 of 264 statements). This is the v1 figure the Stage 6 coverage gate compares against.

**Limits of this method:** small samples per quiet client (quiet clients are pooled for that reason); one laptop; synthetic 0.1 s jobs; in v1 the wait grows with run length, because the backlog grows without bound when arrivals exceed the drain rate, so the noisy numbers depend on `DURATION`; quiet clients' scenarios start together and fire in step (4 jobs every 5 s), not as independent arrivals, which widens the `quiet_only` p95 relative to p50.
