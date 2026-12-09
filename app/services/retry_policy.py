"""What happens after a job fails: retry later, or dead-letter it.

Backoff is v1's exponential full jitter (worker_service._backoff_seconds),
now in milliseconds and taking the random source as an argument so tests
are exact. The wait is spent in the delayed set, never inside a worker.

A job goes to the DLQ (DESIGN.md 4.1, project guide G) when:
- poison:            it has failed on POISON_WORKERS different workers
- attempt_cap:       it has been delivered max_attempts times, which also
                     catches jobs that crash the worker before a failure is
                     recorded (checked at claim time too)
- retries_exhausted: its retries are spent
"""

from __future__ import annotations

import random
from dataclasses import dataclass

POISON_WORKERS = 3
_MAX_EXPONENT = 32  # 2**32 x base is past any cap; avoids huge ints


def next_delay_ms(
    retry_count: int, rng: random.Random, base_ms: int, cap_ms: int
) -> int:
    """Full jitter: uniform in [0, min(cap, base x 2^retry_count))."""
    ceiling = min(cap_ms, base_ms * 2 ** min(retry_count, _MAX_EXPONENT))
    return int(rng.random() * ceiling)


def attempt_exceeded(attempt: int, max_attempts: int) -> bool:
    """At claim: a delivery past the cap goes straight to the DLQ."""
    return attempt > max_attempts


@dataclass(frozen=True)
class FailureOutcome:
    dead: bool
    reason: str | None = None  # poison | attempt_cap | retries_exhausted
    delay_ms: int = 0


def on_failure(
    *,
    retry_count: int,
    max_retries: int,
    attempt: int,
    max_attempts: int,
    distinct_failed_workers: int,
    rng: random.Random,
    base_ms: int,
    cap_ms: int,
) -> FailureOutcome:
    """Decide after a failure has been recorded in job_failures.

    retry_count is the number of retries already used; the requeue that
    follows a RETRY outcome increments it.
    """
    if distinct_failed_workers >= POISON_WORKERS:
        return FailureOutcome(dead=True, reason="poison")
    if attempt >= max_attempts:
        return FailureOutcome(dead=True, reason="attempt_cap")
    if retry_count >= max_retries:
        return FailureOutcome(dead=True, reason="retries_exhausted")
    return FailureOutcome(
        dead=False, delay_ms=next_delay_ms(retry_count, rng, base_ms, cap_ms)
    )
