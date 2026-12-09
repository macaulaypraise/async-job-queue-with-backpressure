"""Overload control on queue time (DESIGN.md D3, CoDel's rule).

The dispatcher reports each job's sojourn (dispatch time minus enqueue time)
with `observe`. Every interval it calls `tick`, which compares the *minimum*
sojourn of each class with that class's target. If even the luckiest job
waited longer than the target, the queue is standing, not a burst that is
draining, and the class is overloaded.

Shedding is ordered (G6):
- any class overloaded            -> shed `normal`
- `high` or `critical` overloaded -> also shed `high`
- `critical` is never shed here

A class with no dispatches in the interval but a backlog uses its head-of-
line age as the sample; with no backlog it is not overloaded. A flag clears
after one interval back under target, because every tick decides afresh;
the minimum-over-an-interval is the hysteresis v1's two watermarks gave.

SojournController is pure: no I/O, time comes in as arguments. `publish`
writes a decision to Redis for admission to read.
"""

from __future__ import annotations

from dataclasses import dataclass, field

from redis.asyncio import Redis

from app.core.lua import Keys

CLASSES = ("critical", "high", "normal")
MIN_RETRY_AFTER_MS = 1_000
MAX_RETRY_AFTER_MS = 60_000


@dataclass(frozen=True)
class ShedDecision:
    """One interval's verdict.

    sample_ms: the minimum sojourn per class, the head-of-line age when
      nothing was dispatched, or None for an idle class.
    retry_after_ms: for each shed class, how long a new job of that class
      would wait now: its own sample, or the worst overloaded sample if it
      had none. Clamped to 1-60 s.
    """

    sample_ms: dict[str, int | None]
    overloaded: dict[str, bool]
    shed: dict[str, bool]
    retry_after_ms: dict[str, int] = field(default_factory=dict)


def _above(sample_ms: int | None, target_ms: int) -> bool:
    return sample_ms is not None and sample_ms > target_ms


def _clamp(ms: int) -> int:
    return max(MIN_RETRY_AFTER_MS, min(MAX_RETRY_AFTER_MS, ms))


class SojournController:
    def __init__(self, targets_ms: dict[str, int], interval_ms: int, start_ms: int):
        missing = set(CLASSES) - set(targets_ms)
        if missing:
            raise ValueError(f"no sojourn target for {sorted(missing)}")
        self.targets_ms = dict(targets_ms)
        self.interval_ms = interval_ms
        self.interval_start_ms = start_ms
        self._min: dict[str, int] = {}

    def observe(self, job_class: str, sojourn_ms: int) -> None:
        current = self._min.get(job_class)
        if current is None or sojourn_ms < current:
            self._min[job_class] = sojourn_ms

    def due(self, now_ms: int) -> bool:
        return now_ms - self.interval_start_ms >= self.interval_ms

    def tick(self, now_ms: int, head_age_ms: dict[str, int | None]) -> ShedDecision:
        """Close the interval: decide, then start a new one.

        `head_age_ms` is the age of the oldest waiting job per class, None
        for a class with no backlog. It is only used for a class that had
        no dispatches in the interval.
        """
        sample = {c: self._min.get(c, head_age_ms.get(c)) for c in CLASSES}
        over = {c: _above(sample[c], self.targets_ms[c]) for c in CLASSES}
        shed = {
            "critical": False,
            "high": over["high"] or over["critical"],
            "normal": any(over.values()),
        }
        worst = max((sample[c] or 0 for c in CLASSES if over[c]), default=0)
        retry = {c: _clamp(sample[c] or worst) for c in CLASSES if shed[c]}

        self._min = {}
        self.interval_start_ms = now_ms
        return ShedDecision(sample, over, shed, retry)


async def publish(
    redis: Redis, keys: Keys, decision: ShedDecision, interval_ms: int
) -> None:
    """Write shed flags for admission to read.

    A flag lives two intervals, so a dispatcher that dies stops shedding
    within two intervals instead of rejecting forever (fails open). Its
    value is the retry hint in ms.
    """
    async with redis.pipeline(transaction=True) as p:
        for c in CLASSES:
            if decision.shed[c]:
                p.set(keys.shed(c), decision.retry_after_ms[c], px=2 * interval_ms)
            else:
                p.delete(keys.shed(c))
        await p.execute()
