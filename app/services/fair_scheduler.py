"""Hierarchical deficit round robin (DESIGN.md 6.1).

Two things live here:

- `refill()`: one call of dispatch.lua, which moves jobs from tenant
  backlogs into the bounded ready stream. This is what production runs.
- `DrrModel`: the same algorithm over in-memory structures. It is the oracle
  the property tests hold dispatch.lua to, and the fast place to test
  fairness. A change to one must be made to the other.

The algorithm, for one call:

    classes take turns in a fixed ring: critical -> high -> normal
    a class turn starts by crediting the class (once per turn)
    inside the class, tenants take turns in their ring:
      a tenant whose backlog is empty leaves the ring, its deficit zeroed
      a tenant at its in-flight cap rotates to the tail, uncredited
      a tenant is credited tenant_quantum x weight once per turn
      while the head job fits:
        past its deadline -> dropped as expired, costs nothing
        cost > tenant deficit -> the tenant's turn ends (rotate, keep deficit)
        tenant hits its cap -> the tenant's turn ends (rotate, keep deficit)
        cost > class deficit -> the class turn ends; the tenant keeps its turn
        otherwise dispatch it: both deficits pay its cost
    a class whose ring is empty, or where no tenant could do anything in a
    full pass, ends its turn with its deficit zeroed (no banked credit)
    the call stops when ready is full, after `batch` jobs, or once every
    class has had a fresh turn with no progress

Turn state survives between calls: `classturn` (current class, credited?)
and `visit:{class}` (head tenant already credited), so a call that stops
mid-turn never credits anyone twice (DRR trap 1).
"""

from __future__ import annotations

import math
from collections import deque
from dataclasses import dataclass, field
from typing import TYPE_CHECKING

from app.core.lua import BacklogEntry

if TYPE_CHECKING:
    from app.config import Settings
    from app.core.clock import Clock
    from app.core.lua import Scripts

CLASSES = ("critical", "high", "normal")
NEXT_CLASS = {"critical": "high", "high": "normal", "normal": "critical"}

# Why a call stopped. The dispatcher sleeps only after IDLE.
READY_FULL = "ready_full"
BATCH = "batch"
IDLE = "idle"

# Why a class turn ended (internal).
_CLASS_SPENT = "class_spent"
_CLASS_EMPTY = "class_empty"
_NO_ELIGIBLE = "no_eligible"


@dataclass(frozen=True)
class DispatchParams:
    ready_bound: int
    batch: int
    tenant_quantum: int
    class_credit: dict[str, int]
    default_weight: int
    default_max_inflight: int

    @staticmethod
    def class_credits(quanta: dict[str, int], max_cost: int) -> dict[str, int]:
        """Scale the class quanta so the smallest still covers one max-cost job.

        Quanta 60/30/10 with MAX_COST_UNITS 100 credit 600/300/100: the same
        ratios, and no class needs several turns for one job (trap 5, at
        the class level).
        """
        unit = math.ceil(max_cost / min(quanta.values()))
        return {c: quanta[c] * unit for c in CLASSES}

    @classmethod
    def from_settings(cls, s: Settings) -> DispatchParams:
        quanta = s.class_quanta.model_dump()
        return cls(
            ready_bound=s.ready_bound,
            batch=s.dispatch_batch,
            tenant_quantum=s.tenant_quantum,
            class_credit=cls.class_credits(quanta, s.max_cost_units),
            default_weight=s.tenant_defaults.weight,
            default_max_inflight=s.tenant_defaults.max_inflight,
        )


@dataclass(frozen=True)
class Dispatched:
    job_id: str
    tenant: str
    job_class: str
    cost: int
    sojourn_ms: int


@dataclass(frozen=True)
class Expired:
    job_id: str
    tenant: str
    job_class: str


@dataclass(frozen=True)
class DispatchResult:
    dispatched: list[Dispatched]
    expired: list[Expired]
    stop: str


@dataclass(frozen=True)
class ReadyEntry:
    """A ready-stream entry, as the model keeps it."""

    job_id: str
    tenant: str
    job_class: str
    cost: int
    enqueued_ms: int
    deadline_ms: int


async def refill(
    scripts: Scripts, clock: Clock, params: DispatchParams
) -> DispatchResult:
    """One dispatch.lua call at the clock's current time."""
    return await scripts.dispatch(clock.now_ms(), params)


# ── Reference model ──────────────────────────────────────────────────────────


@dataclass
class DrrModel:
    """dispatch.lua over Python structures, plus the scripts that feed it.

    `push` mirrors relay_push.lua and `ack` mirrors ack.lua, so a property
    test can drive the model and Redis with the same operations.
    """

    params: DispatchParams
    backlog: dict[tuple[str, str], deque[BacklogEntry]] = field(default_factory=dict)
    ring: dict[str, deque[str]] = field(
        default_factory=lambda: {c: deque() for c in CLASSES}
    )
    deficit: dict[str, dict[str, int]] = field(
        default_factory=lambda: {c: {} for c in CLASSES}
    )
    visit: dict[str, str | None] = field(default_factory=lambda: dict.fromkeys(CLASSES))
    class_deficit: dict[str, int] = field(
        default_factory=lambda: dict.fromkeys(CLASSES, 0)
    )
    class_cur: str = "critical"
    class_credited: bool = False
    inflight: dict[str, int] = field(default_factory=dict)
    cfg: dict[str, tuple[int, int]] = field(default_factory=dict)  # weight, cap
    ready: list[ReadyEntry] = field(default_factory=list)
    live: set[str] = field(default_factory=set)

    # ── feeding and draining (relay_push.lua, ack.lua) ──────────────────────

    def push(self, tenant: str, job_class: str, entry: BacklogEntry) -> bool:
        if entry.job_id in self.live:
            return False
        self.live.add(entry.job_id)
        self.backlog.setdefault((job_class, tenant), deque()).append(entry)
        if tenant not in self.ring[job_class]:
            self.ring[job_class].append(tenant)
        return True

    def ack(self, job_id: str, cost_delta: int = 0) -> None:
        [entry] = [e for e in self.ready if e.job_id == job_id]
        self.ready.remove(entry)
        t = entry.tenant
        self.inflight[t] = self.inflight.get(t, 0) - 1
        if self.inflight[t] <= 0:
            del self.inflight[t]
        self.live.discard(job_id)
        active = t in self.ring[entry.job_class]
        if cost_delta > 0 or (cost_delta < 0 and active):
            d = self.deficit[entry.job_class]
            d[t] = d.get(t, 0) - cost_delta

    def set_cfg(self, tenant: str, weight: int, max_inflight: int) -> None:
        self.cfg[tenant] = (weight, max_inflight)

    # ── dispatch.lua ────────────────────────────────────────────────────────

    def dispatch(self, now_ms: int) -> DispatchResult:
        p = self.params
        out = _Out(room=p.ready_bound - len(self.ready), batch=p.batch)
        idle_classes = 0
        stop = IDLE
        while True:
            if out.done >= p.batch:
                stop = BATCH
                break
            if out.room <= 0:
                stop = READY_FULL
                break
            c = self.class_cur
            if not self.ring[c]:
                self._end_class_turn(zero=True)
                idle_classes += 1
                if idle_classes >= len(CLASSES):
                    break
                continue
            fresh = not self.class_credited
            if fresh:
                self.class_deficit[c] += p.class_credit[c]
                self.class_credited = True
            reason, progressed = self._serve(c, now_ms, out)
            if reason in (BATCH, READY_FULL):
                stop = reason
                break
            self._end_class_turn(zero=reason != _CLASS_SPENT)
            # Only a fresh turn that did nothing counts: a turn resumed from
            # the last call may end at once with its deficit spent, and the
            # class still deserves its fresh turn in this call (work
            # conservation). A call resumes at most one turn per class.
            if progressed:
                idle_classes = 0
            elif fresh:
                idle_classes += 1
            if idle_classes >= len(CLASSES):
                break
        return DispatchResult(out.dispatched, out.expired, stop)

    def _end_class_turn(self, *, zero: bool) -> None:
        if zero:
            self.class_deficit[self.class_cur] = 0
        self.class_cur = NEXT_CLASS[self.class_cur]
        self.class_credited = False

    def _cfg(self, tenant: str) -> tuple[int, int]:
        p = self.params
        return self.cfg.get(tenant, (p.default_weight, p.default_max_inflight))

    def _rotate(self, c: str) -> None:
        self.ring[c].rotate(-1)
        self.visit[c] = None

    def _leave(self, c: str, t: str) -> None:
        self.ring[c].popleft()
        self.deficit[c].pop(t, None)
        self.visit[c] = None
        self.backlog.pop((c, t), None)

    def _serve(self, c: str, now_ms: int, out: _Out) -> tuple[str, bool]:
        """Tenant-level DRR inside class `c`. Returns (why it ended, progressed)."""
        p = self.params
        progressed = False
        misses = 0  # consecutive tenants that could do nothing
        while True:
            if out.done >= p.batch:
                return BATCH, progressed
            if out.room <= 0:
                return READY_FULL, progressed
            ring = self.ring[c]
            if not ring:
                return _CLASS_EMPTY, progressed
            if misses >= len(ring):
                return _NO_ELIGIBLE, progressed
            t = ring[0]
            queue = self.backlog.get((c, t))
            if not queue:
                self._leave(c, t)
                continue
            weight, cap = self._cfg(t)
            resumed = self.visit[c] == t  # credited by an earlier call or turn
            if not resumed:
                if self.inflight.get(t, 0) >= cap:
                    self._rotate(c)  # capped: no credit (trap 2)
                    misses += 1
                    continue
                d = self.deficit[c]
                d[t] = d.get(t, 0) + p.tenant_quantum * weight
                self.visit[c] = t

            # The tenant's turn.
            while True:
                if out.done >= p.batch:
                    return BATCH, progressed
                if out.room <= 0:
                    return READY_FULL, progressed
                if not queue:
                    self._leave(c, t)
                    break
                head = queue[0]
                if 0 < head.deadline_ms <= now_ms:
                    queue.popleft()  # expired: costs nothing (trap 4)
                    self.live.discard(head.job_id)
                    out.expired.append(Expired(head.job_id, t, c))
                    out.done += 1
                    progressed, misses = True, 0
                    continue
                if (
                    head.cost > self.deficit[c].get(t, 0)
                    or self.inflight.get(t, 0) >= cap
                ):
                    self._rotate(c)
                    misses += 0 if resumed else 1  # resumed: owed a fresh turn
                    break
                if head.cost > self.class_deficit[c]:
                    return _CLASS_SPENT, progressed
                queue.popleft()
                self.deficit[c][t] -= head.cost
                self.class_deficit[c] -= head.cost
                self.ready.append(
                    ReadyEntry(
                        head.job_id,
                        t,
                        c,
                        head.cost,
                        head.enqueued_ms,
                        head.deadline_ms,
                    )
                )
                self.inflight[t] = self.inflight.get(t, 0) + 1
                out.room -= 1
                out.done += 1
                out.dispatched.append(
                    Dispatched(
                        head.job_id, t, c, head.cost, max(0, now_ms - head.enqueued_ms)
                    )
                )
                progressed, misses = True, 0


@dataclass
class _Out:
    room: int
    batch: int
    done: int = 0
    dispatched: list[Dispatched] = field(default_factory=list)
    expired: list[Expired] = field(default_factory=list)
