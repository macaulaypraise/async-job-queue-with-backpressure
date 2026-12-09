"""
Lua script registry: the only place that builds KEYS and ARGV.

Every move of a job between backlog, ready and delayed is one atomic script
(ground rule 5). Scripts are loaded from app/lua/ once, registered with
redis-py (EVALSHA, falling back to EVAL after a Redis restart), and exposed
as typed coroutines. The Redis key layout is DESIGN.md 4.2, under one prefix
so v2 keys never collide with v1's `queue:*` keys while both run.
"""

from dataclasses import dataclass
from enum import IntEnum
from pathlib import Path
from typing import TYPE_CHECKING, Any

from redis.asyncio import Redis
from redis.commands.core import AsyncScript
from redis.exceptions import ResponseError

if TYPE_CHECKING:
    from app.services.fair_scheduler import DispatchParams, DispatchResult

LUA_DIR = Path(__file__).resolve().parent.parent / "lua"
WORKER_GROUP = "workers"
DLQ_MAXLEN = 10_000
_SEP = "|"


@dataclass(frozen=True)
class Keys:
    """DESIGN.md 4.2, namespaced."""

    prefix: str = "ajqb:"

    def backlog(self, job_class: str, tenant: str) -> str:
        return f"{self.prefix}backlog:{job_class}:{tenant}"

    def active(self, job_class: str) -> str:
        return f"{self.prefix}active:{job_class}"

    def activeset(self, job_class: str) -> str:
        return f"{self.prefix}activeset:{job_class}"

    def deficit(self, job_class: str) -> str:
        return f"{self.prefix}deficit:{job_class}"

    def bucket(self, tenant: str) -> str:
        return f"{self.prefix}bucket:{tenant}"

    def shed(self, job_class: str) -> str:
        return f"{self.prefix}shed:{job_class}"

    def visit(self, job_class: str) -> str:
        return f"{self.prefix}visit:{job_class}"

    def tenantcfg(self, tenant: str) -> str:
        return f"{self.prefix}tenantcfg:{tenant}"

    @property
    def classdeficit(self) -> str:
        return f"{self.prefix}classdeficit"

    @property
    def classturn(self) -> str:
        return f"{self.prefix}classturn"

    @property
    def live(self) -> str:
        return f"{self.prefix}live"

    @property
    def ready(self) -> str:
        return f"{self.prefix}ready"

    @property
    def delayed(self) -> str:
        return f"{self.prefix}delayed"

    @property
    def dlq(self) -> str:
        return f"{self.prefix}dlq"

    @property
    def inflight(self) -> str:
        return f"{self.prefix}inflight"


def _field(value: str) -> str:
    if _SEP in value:
        raise ValueError(f"{_SEP!r} is the entry separator: {value!r}")
    return value


@dataclass(frozen=True)
class BacklogEntry:
    """What the dispatcher needs to decide without another lookup."""

    job_id: str
    cost: int
    enqueued_ms: int
    deadline_ms: int = 0  # 0 = no deadline

    def encode(self) -> str:
        return _SEP.join(
            (
                _field(self.job_id),
                str(self.cost),
                str(self.enqueued_ms),
                str(self.deadline_ms),
            )
        )

    @classmethod
    def decode(cls, raw: str) -> BacklogEntry:
        job_id, cost, enqueued, deadline = raw.split(_SEP)
        return cls(job_id, int(cost), int(enqueued), int(deadline))


@dataclass(frozen=True)
class DelayedMember:
    """A retry waiting in the delayed set; promote.lua parses this format."""

    job_class: str
    tenant: str
    entry: BacklogEntry

    def encode(self) -> str:
        return _SEP.join(
            (_field(self.job_class), _field(self.tenant), self.entry.encode())
        )

    @classmethod
    def decode(cls, raw: str) -> DelayedMember:
        job_class, tenant, rest = raw.split(_SEP, 2)
        return cls(job_class, tenant, BacklogEntry.decode(rest))


@dataclass(frozen=True)
class AdmitResult:
    allowed: bool
    reason: str | None = None  # quota | backlog | overloaded | too_large
    retry_after_ms: int = 0


class Outcome(IntEnum):
    """Result of a script that moves a delivered entry (ack, retry, dead)."""

    DONE = 1
    NOT_OWNER = 0  # another consumer owns the entry: do nothing
    GONE = -1  # entry already acked/deleted or never pending: do nothing


class Scripts:
    def __init__(self, redis: Redis, keys: Keys | None = None) -> None:
        self.redis = redis
        self.keys = keys or Keys()
        self._scripts: dict[str, AsyncScript] = {
            path.stem: redis.register_script(path.read_text())
            for path in sorted(LUA_DIR.glob("*.lua"))
        }

    async def _run(self, name: str, keys: list[str], args: list[Any]) -> Any:
        return await self._scripts[name](keys=keys, args=args)

    async def admit(
        self,
        tenant: str,
        job_class: str,
        cost: int,
        now_ms: int,
        rate: float,
        burst: int,
        backlog_cap: int,
    ) -> AdmitResult:
        k = self.keys
        reply = await self._run(
            "admit",
            [k.bucket(tenant)]
            + [k.backlog(c, tenant) for c in ("critical", "high", "normal")]
            + [k.shed(job_class)],
            [cost, now_ms, rate, burst, backlog_cap],
        )
        if reply[0] == 1:
            return AdmitResult(allowed=True)
        return AdmitResult(allowed=False, reason=reply[1], retry_after_ms=int(reply[2]))

    async def relay_push(
        self, tenant: str, job_class: str, entry: BacklogEntry
    ) -> bool:
        k = self.keys
        reply = await self._run(
            "relay_push",
            [
                k.live,
                k.backlog(job_class, tenant),
                k.active(job_class),
                k.activeset(job_class),
            ],
            [entry.job_id, tenant, entry.encode()],
        )
        return bool(reply == 1)

    async def promote(self, now_ms: int, batch: int) -> int:
        k = self.keys
        return int(
            await self._run(
                "promote", [k.delayed, k.dlq], [now_ms, batch, k.prefix, DLQ_MAXLEN]
            )
        )

    async def renew(self, entry_id: str, consumer: str) -> bool:
        reply = await self._run(
            "renew", [self.keys.ready], [WORKER_GROUP, consumer, entry_id]
        )
        return bool(reply == 1)

    async def ack(
        self,
        entry_id: str,
        consumer: str,
        job_id: str,
        tenant: str,
        job_class: str,
        cost_delta: int = 0,
    ) -> Outcome:
        k = self.keys
        reply = await self._run(
            "ack",
            [k.ready, k.inflight, k.live, k.deficit(job_class), k.activeset(job_class)],
            [WORKER_GROUP, consumer, entry_id, job_id, tenant, cost_delta],
        )
        return Outcome(int(reply))

    async def retry(
        self, entry_id: str, consumer: str, member: DelayedMember, due_ms: int
    ) -> Outcome:
        k = self.keys
        reply = await self._run(
            "retry",
            [k.ready, k.inflight, k.delayed],
            [WORKER_GROUP, consumer, entry_id, member.tenant, due_ms, member.encode()],
        )
        return Outcome(int(reply))

    async def dead(
        self,
        entry_id: str,
        consumer: str,
        job_id: str,
        tenant: str,
        job_class: str,
        reason: str,
        now_ms: int,
        failures_json: str = "[]",
    ) -> Outcome:
        k = self.keys
        reply = await self._run(
            "dead",
            [k.ready, k.inflight, k.live, k.dlq],
            [
                WORKER_GROUP,
                consumer,
                entry_id,
                job_id,
                tenant,
                job_class,
                reason,
                now_ms,
                DLQ_MAXLEN,
                failures_json,
            ],
        )
        return Outcome(int(reply))

    async def dispatch(self, now_ms: int, params: DispatchParams) -> DispatchResult:
        from app.services.fair_scheduler import (
            CLASSES,
            Dispatched,
            DispatchResult,
            Expired,
        )

        k = self.keys
        dispatched, expired, stop = await self._run(
            "dispatch",
            [k.ready, k.inflight, k.live, k.classdeficit, k.classturn],
            [
                k.prefix,
                now_ms,
                params.ready_bound,
                params.batch,
                params.tenant_quantum,
                *(params.class_credit[c] for c in CLASSES),
                params.default_weight,
                params.default_max_inflight,
            ],
        )
        return DispatchResult(
            dispatched=[
                Dispatched(job, tenant, cls, int(cost), int(sojourn))
                for job, tenant, cls, cost, sojourn in dispatched
            ],
            expired=[Expired(job, tenant, cls) for job, tenant, cls in expired],
            stop=stop,
        )


async def ensure_worker_group(redis: Redis, keys: Keys | None = None) -> None:
    """Create the `workers` group on the ready stream (the v1 NOGROUP fix).

    Starts at id 0 so entries added before the group existed are delivered.
    Safe to call on every start.
    """
    stream = (keys or Keys()).ready
    try:
        await redis.xgroup_create(stream, WORKER_GROUP, id="0", mkstream=True)
    except ResponseError as e:
        if "BUSYGROUP" not in str(e):
            raise
