"""dispatch.lua and DrrModel agree, step for step (staged guide, Stage 6 gate).

Hypothesis drives both with the same random operations: relay pushes
(including duplicates and jobs with past deadlines), clock moves, dispatch
calls, worker acks with cost corrections, and tenant config changes. After
every step the whole Redis state must equal the model's: ready stream,
backlogs, rings, deficits, turn markers, in-flight counts and the live set.

Isolation. tests/lua and tests/integration flush Redis DB 1 before every
test and write job ids like "j1" under the default `ajqb:` prefix. A
property run sharing that DB fails in ways Hypothesis then reports as
flaky. So this test uses its own DB and a key prefix unique to each
machine, never flushes, deletes only its own keys, and checks a marker key
on every step: if anything wipes its state, the failure says so.
"""

import asyncio
import pprint
import uuid
from urllib.parse import urlsplit, urlunsplit

from hypothesis import strategies as st
from hypothesis.stateful import (
    RuleBasedStateMachine,
    initialize,
    invariant,
    precondition,
    rule,
)
from redis.asyncio import Redis

from app.config import get_settings
from app.core.lua import (
    WORKER_GROUP,
    BacklogEntry,
    Keys,
    Outcome,
    Scripts,
    ensure_worker_group,
)
from app.services.fair_scheduler import (
    CLASSES,
    DispatchParams,
    DrrModel,
    ReadyEntry,
)

TENANTS = ("a", "b", "c", "d")
START_MS = 1_700_000_000_000
PROPERTY_DB = 14  # not the DB that tests/lua and tests/integration flush


def property_redis_url() -> str:
    url = urlsplit(get_settings().redis_url)
    return urlunsplit(url._replace(path=f"/{PROPERTY_DB}"))


class RedisInterference(RuntimeError):
    """Another client flushed or rewrote this machine's keys."""

    def __init__(self, marker: str) -> None:
        super().__init__(
            f"marker {marker} is gone: another client flushed Redis DB "
            f"{PROPERTY_DB} during the run. This is not a scheduler bug."
        )


def _ints(h: dict[str, str]) -> dict[str, int]:
    """Hash -> ints, zeros dropped (HDEL and a stored 0 mean the same)."""
    return {k: int(v) for k, v in h.items() if int(v) != 0}


async def redis_state(r: Redis, s: Scripts, marker: str) -> dict:
    """The whole scheduler state in two round trips."""
    k = s.keys
    backlog_keys = await r.keys(f"{k.prefix}backlog:*")
    async with r.pipeline(transaction=True) as p:
        p.exists(marker)
        p.xrange(k.ready)
        for key in backlog_keys:
            p.lrange(key, 0, -1)
        for c in CLASSES:
            p.lrange(k.active(c), 0, -1)
            p.smembers(k.activeset(c))
            p.hgetall(k.deficit(c))
            p.get(k.visit(c))
        p.hgetall(k.classturn)
        p.hgetall(k.classdeficit)
        p.hgetall(k.inflight)
        p.smembers(k.live)
        replies = iter(await p.execute())

    if not next(replies):
        raise RedisInterference(marker)
    ready = [
        ReadyEntry(
            f["job_id"],
            f["tenant"],
            f["class"],
            int(f["cost"]),
            int(f["enqueued_ms"]),
            int(f["deadline_ms"]),
        )
        for _, f in next(replies)
    ]
    backlog = {}
    for key in backlog_keys:
        cls, tenant = key.removeprefix(f"{k.prefix}backlog:").split(":")
        backlog[(cls, tenant)] = [BacklogEntry.decode(x) for x in next(replies)]
    rings, deficits, visits = {}, {}, {}
    for c in CLASSES:
        ring, members = next(replies), next(replies)
        assert len(ring) == len(set(ring)), f"tenant twice in ring {c}: {ring}"
        assert set(ring) == members, f"ring {c} {ring} != set {members}"
        rings[c] = ring
        deficits[c] = _ints(next(replies))
        visits[c] = next(replies)
    turn = next(replies)
    return {
        "ready": ready,
        "backlog": backlog,
        "ring": rings,
        "deficit": deficits,
        "visit": visits,
        "class_turn": (turn.get("cur", "critical"), turn.get("credited") == "1"),
        "class_deficit": _ints(next(replies)),
        "inflight": _ints(next(replies)),
        "live": next(replies),
    }


def model_state(m: DrrModel) -> dict:
    return {
        "ready": list(m.ready),
        "backlog": {key: list(q) for key, q in m.backlog.items() if q},
        "ring": {c: list(m.ring[c]) for c in CLASSES},
        "deficit": {c: {t: d for t, d in m.deficit[c].items() if d} for c in CLASSES},
        "visit": dict(m.visit),
        "class_deficit": {c: d for c, d in m.class_deficit.items() if d},
        "class_turn": (m.class_cur, m.class_credited),
        "inflight": {t: n for t, n in m.inflight.items() if n},
        "live": set(m.live),
    }


class DispatchMachine(RuleBasedStateMachine):
    def __init__(self) -> None:
        super().__init__()
        self.loop = asyncio.new_event_loop()
        self.redis = Redis.from_url(
            property_redis_url(), decode_responses=True, protocol=2
        )
        keys = Keys(prefix=f"prop:{uuid.uuid4().hex[:12]}:")
        self.scripts = Scripts(self.redis, keys)
        self.marker = f"{keys.prefix}marker"
        self.run(self.redis.set(self.marker, 1))
        self.run(ensure_worker_group(self.redis, keys))
        self.now = START_MS
        self.next_id = 0

    def run(self, coro):
        return self.loop.run_until_complete(coro)

    def expect(self, ok: bool, what: str) -> None:
        """A rule's own check. If it fails because something wiped this
        machine's keys, say that instead of reporting a mismatch."""
        if not ok:
            if not self.run(self.redis.exists(self.marker)):
                raise RedisInterference(self.marker)
            raise AssertionError(what)

    def teardown(self) -> None:
        mine = self.run(self.redis.keys(f"{self.scripts.keys.prefix}*"))
        if mine:
            self.run(self.redis.delete(*mine))
        self.run(self.redis.aclose())
        self.loop.close()

    @initialize(
        bound=st.integers(1, 6),
        batch=st.integers(1, 8),
        quantum=st.integers(1, 6),
        quanta=st.tuples(*[st.integers(1, 5)] * 3),
        weight=st.integers(1, 3),
        cap=st.integers(1, 4),
        data=st.data(),
    )
    def configure(self, bound, batch, quantum, quanta, weight, cap, data):
        self.max_cost = data.draw(st.integers(1, quantum), label="max_cost")
        self.params = DispatchParams(
            ready_bound=bound,
            batch=batch,
            tenant_quantum=quantum,
            class_credit=DispatchParams.class_credits(
                dict(zip(CLASSES, quanta, strict=True)), self.max_cost
            ),
            default_weight=weight,
            default_max_inflight=cap,
        )
        self.model = DrrModel(self.params)

    # ── operations ──────────────────────────────────────────────────────────

    @rule(
        tenant=st.sampled_from(TENANTS),
        job_class=st.sampled_from(CLASSES),
        data=st.data(),
        waited=st.integers(0, 5000),
        deadline=st.sampled_from(["none", "past", "soon", "later"]),
    )
    def push(self, tenant, job_class, data, waited, deadline):
        cost = data.draw(st.integers(1, self.max_cost), label="cost")
        self.next_id += 1
        deadline_ms = {
            "none": 0,
            "past": self.now - 1,
            "soon": self.now + 500,
            "later": self.now + 60_000,
        }[deadline]
        entry = BacklogEntry(f"j{self.next_id}", cost, self.now - waited, deadline_ms)
        got = self.run(self.scripts.relay_push(tenant, job_class, entry))
        want = self.model.push(tenant, job_class, entry)
        self.expect(
            got is want is True, f"relay_push {entry}: redis {got}, model {want}"
        )

    @precondition(lambda self: bool(self.model.live))
    @rule(data=st.data())
    def push_duplicate(self, data):
        job = data.draw(st.sampled_from(sorted(self.model.live)))
        entry = BacklogEntry(job, 1, self.now)
        got = self.run(self.scripts.relay_push("a", "normal", entry))
        want = self.model.push("a", "normal", entry)
        self.expect(
            got is want is False, f"duplicate push {job}: redis {got}, model {want}"
        )

    @rule(ms=st.integers(0, 2000))
    def advance(self, ms):
        self.now += ms

    @rule()
    def dispatch(self):
        got = self.run(self.scripts.dispatch(self.now, self.params))
        want = self.model.dispatch(self.now)
        self.expect(got == want, f"dispatch:\nredis {got}\nmodel {want}")

    @precondition(lambda self: bool(self.model.ready))
    @rule(n=st.integers(1, 3), delta=st.integers(-3, 3))
    def complete(self, n, delta):
        k = self.scripts.keys
        reply = self.run(
            self.redis.xreadgroup(WORKER_GROUP, "w", {k.ready: ">"}, count=n)
        )
        entries = reply[0][1] if reply else []
        expected = [e.job_id for e in self.model.ready[: len(entries)]]
        got_ids = [f["job_id"] for _, f in entries]
        self.expect(got_ids == expected, f"read {got_ids}, model ready {expected}")
        for entry_id, f in entries:
            out = self.run(
                self.scripts.ack(
                    entry_id, "w", f["job_id"], f["tenant"], f["class"], delta
                )
            )
            self.expect(out is Outcome.DONE, f"ack {f['job_id']}: {out!r}")
            self.model.ack(f["job_id"], delta)

    @rule(
        tenant=st.sampled_from(TENANTS),
        weight=st.integers(1, 3),
        cap=st.integers(1, 4),
    )
    def configure_tenant(self, tenant, weight, cap):
        key = self.scripts.keys.tenantcfg(tenant)
        self.run(self.redis.hset(key, mapping={"weight": weight, "max_inflight": cap}))
        self.model.set_cfg(tenant, weight, cap)

    # ── the property ────────────────────────────────────────────────────────

    @invariant()
    def same_state(self):
        if not hasattr(self, "model"):
            return
        got = self.run(redis_state(self.redis, self.scripts, self.marker))
        want = model_state(self.model)
        diff = {
            key: {"redis": got[key], "model": want[key]}
            for key in want
            if got[key] != want[key]
        }
        assert not diff, "Redis and DrrModel differ:\n" + pprint.pformat(diff)

    @invariant()
    def live_is_backlog_plus_ready(self):
        if not hasattr(self, "model"):
            return
        held = {e.job_id for q in self.model.backlog.values() for e in q}
        held |= {e.job_id for e in self.model.ready}
        assert held == self.model.live


TestDispatchMatchesModel = DispatchMachine.TestCase
