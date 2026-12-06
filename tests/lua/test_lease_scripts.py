"""renew, ack, retry, dead: owner-only, and side effects only when the call
deleted the entry (docs/spikes.md SP2-SP3)."""

import json

from redis.asyncio import Redis

from app.core.lua import WORKER_GROUP, BacklogEntry, DelayedMember, Outcome, Scripts

TENANT, CLS = "t1", "normal"


async def deliver(redis: Redis, scripts: Scripts, consumer: str, job_id: str) -> str:
    """Put a job in ready as the dispatcher will, and deliver it to `consumer`."""
    k = scripts.keys
    await redis.xadd(k.ready, {"job_id": job_id, "tenant": TENANT, "class": CLS})
    await redis.hincrby(k.inflight, TENANT, 1)
    await redis.sadd(k.live, job_id)
    reply = await redis.xreadgroup(WORKER_GROUP, consumer, {k.ready: ">"}, count=1)
    return reply[0][1][0][0]


async def steal(redis: Redis, scripts: Scripts, entry_id: str, to: str) -> None:
    """Another worker reclaims the entry (what XREADGROUP ... CLAIM does)."""
    await redis.xclaim(scripts.keys.ready, WORKER_GROUP, to, 0, [entry_id])


async def pending(redis: Redis, scripts: Scripts, entry_id: str) -> dict | None:
    rows = await redis.xpending_range(
        scripts.keys.ready, WORKER_GROUP, min=entry_id, max=entry_id, count=1
    )
    return rows[0] if rows else None


async def inflight(redis: Redis, scripts: Scripts) -> int:
    return int(await redis.hget(scripts.keys.inflight, TENANT) or 0)


# ── renew ────────────────────────────────────────────────────────────────────


async def test_owner_renews_and_the_idle_time_resets(scripts, redis):
    e = await deliver(redis, scripts, "w1", "j1")
    # Age the lease without sleeping. JUSTID keeps the delivery count at 1.
    await redis.xclaim(
        scripts.keys.ready, WORKER_GROUP, "w1", 0, [e], idle=60_000, justid=True
    )
    assert (await pending(redis, scripts, e))["time_since_delivered"] >= 60_000

    assert await scripts.renew(e, "w1") is True
    p = await pending(redis, scripts, e)
    assert p["time_since_delivered"] < 1000
    assert p["times_delivered"] == 1  # a renewal is not a delivery


async def test_renew_by_a_stale_worker_fails_and_steals_nothing(scripts, redis):
    e = await deliver(redis, scripts, "w1", "j1")
    await steal(redis, scripts, e, to="w2")
    assert await scripts.renew(e, "w1") is False
    assert (await pending(redis, scripts, e))["consumer"] == "w2"


async def test_renew_of_a_gone_entry_fails(scripts, redis):
    e = await deliver(redis, scripts, "w1", "j1")
    await scripts.ack(e, "w1", "j1", TENANT, CLS)
    assert await scripts.renew(e, "w1") is False


# ── ack ──────────────────────────────────────────────────────────────────────


async def test_ack_removes_the_entry_and_its_bookkeeping(scripts, redis):
    k = scripts.keys
    e = await deliver(redis, scripts, "w1", "j1")
    assert await scripts.ack(e, "w1", "j1", TENANT, CLS) is Outcome.DONE
    assert await redis.xlen(k.ready) == 0
    assert await pending(redis, scripts, e) is None
    assert not await redis.sismember(k.live, "j1")
    assert await redis.hexists(k.inflight, TENANT) == 0  # 1 -> 0 removes the field


async def test_a_repeated_ack_changes_nothing(scripts, redis):
    e1 = await deliver(redis, scripts, "w1", "j1")
    await deliver(redis, scripts, "w1", "j2")  # inflight 2
    assert await scripts.ack(e1, "w1", "j1", TENANT, CLS) is Outcome.DONE
    assert await scripts.ack(e1, "w1", "j1", TENANT, CLS) is Outcome.GONE
    assert await inflight(redis, scripts) == 1  # decremented once, not twice


async def test_stale_worker_cannot_ack_and_the_owner_acks_once(scripts, redis):
    """The fencing case: w1 pauses, w2 reclaims; only w2's ack counts."""
    e = await deliver(redis, scripts, "w1", "j1")
    await steal(redis, scripts, e, to="w2")
    assert await scripts.ack(e, "w1", "j1", TENANT, CLS) is Outcome.NOT_OWNER
    assert await redis.xlen(scripts.keys.ready) == 1
    assert await inflight(redis, scripts) == 1
    assert await scripts.ack(e, "w2", "j1", TENANT, CLS) is Outcome.DONE
    assert await inflight(redis, scripts) == 0


async def test_underestimated_cost_is_charged_even_to_an_idle_tenant(scripts, redis):
    e = await deliver(redis, scripts, "w1", "j1")
    await scripts.ack(e, "w1", "j1", TENANT, CLS, cost_delta=5)
    assert int(await redis.hget(scripts.keys.deficit(CLS), TENANT)) == -5


async def test_overestimate_is_refunded_only_while_the_tenant_is_active(scripts, redis):
    k = scripts.keys
    e1 = await deliver(redis, scripts, "w1", "j1")
    await scripts.ack(e1, "w1", "j1", TENANT, CLS, cost_delta=-4)
    assert await redis.hget(k.deficit(CLS), TENANT) is None  # idle: no credit banked

    await redis.sadd(k.activeset(CLS), TENANT)
    e2 = await deliver(redis, scripts, "w1", "j2")
    await scripts.ack(e2, "w1", "j2", TENANT, CLS, cost_delta=-4)
    assert int(await redis.hget(k.deficit(CLS), TENANT)) == 4


# ── retry ────────────────────────────────────────────────────────────────────


def member(job_id: str) -> DelayedMember:
    return DelayedMember(CLS, TENANT, BacklogEntry(job_id, cost=2, enqueued_ms=1))


async def test_retry_moves_the_job_from_ready_to_delayed(scripts, redis):
    k = scripts.keys
    e = await deliver(redis, scripts, "w1", "j1")
    out = await scripts.retry(e, "w1", member("j1"), due_ms=5000)
    assert out is Outcome.DONE
    assert await redis.xlen(k.ready) == 0
    assert await redis.zrange(k.delayed, 0, -1, withscores=True) == [
        (member("j1").encode(), 5000.0)
    ]
    assert await redis.sismember(k.live, "j1")  # Redis still holds the job
    assert await inflight(redis, scripts) == 0


async def test_retry_by_a_stale_worker_creates_no_second_copy(scripts, redis):
    k = scripts.keys
    e = await deliver(redis, scripts, "w1", "j1")
    await steal(redis, scripts, e, to="w2")
    assert await scripts.retry(e, "w1", member("j1"), 5000) is Outcome.NOT_OWNER
    assert await redis.zcard(k.delayed) == 0
    assert await redis.xlen(k.ready) == 1


async def test_a_repeated_retry_adds_nothing(scripts, redis):
    e = await deliver(redis, scripts, "w1", "j1")
    await scripts.retry(e, "w1", member("j1"), 5000)
    assert await scripts.retry(e, "w1", member("j1"), 9000) is Outcome.GONE
    assert await redis.zscore(scripts.keys.delayed, member("j1").encode()) == 5000


async def test_retried_job_comes_back_through_promote(scripts, redis):
    k = scripts.keys
    e = await deliver(redis, scripts, "w1", "j1")
    await scripts.retry(e, "w1", member("j1"), due_ms=5000)
    assert await scripts.promote(now_ms=5000, batch=10) == 1
    [raw] = await redis.lrange(k.backlog(CLS, TENANT), 0, -1)
    assert BacklogEntry.decode(raw).job_id == "j1"


# ── dead ─────────────────────────────────────────────────────────────────────


async def test_dead_moves_the_job_to_the_dlq_with_its_failures(scripts, redis):
    k = scripts.keys
    e = await deliver(redis, scripts, "w1", "j1")
    chain = json.dumps([{"attempt": 1, "worker_id": "w1", "error": "boom"}])
    reason = "retries_exhausted"
    out = await scripts.dead(e, "w1", "j1", TENANT, CLS, reason, 1234, chain)
    assert out is Outcome.DONE
    assert await redis.xlen(k.ready) == 0
    assert not await redis.sismember(k.live, "j1")
    assert await inflight(redis, scripts) == 0
    [(_, fields)] = await redis.xrange(k.dlq)
    assert fields == {
        "job_id": "j1",
        "tenant": TENANT,
        "class": CLS,
        "reason": "retries_exhausted",
        "dead_at_ms": "1234",
        "failures": chain,
    }


async def test_dead_by_a_stale_worker_does_nothing(scripts, redis):
    e = await deliver(redis, scripts, "w1", "j1")
    await steal(redis, scripts, e, to="w2")
    out = await scripts.dead(e, "w1", "j1", TENANT, CLS, "poison", 1)
    assert out is Outcome.NOT_OWNER
    assert await redis.xlen(scripts.keys.dlq) == 0


async def test_a_repeated_dead_writes_one_dlq_entry(scripts, redis):
    e = await deliver(redis, scripts, "w1", "j1")
    await scripts.dead(e, "w1", "j1", TENANT, CLS, "poison", 1)
    assert await scripts.dead(e, "w1", "j1", TENANT, CLS, "poison", 2) is Outcome.GONE
    assert await redis.xlen(scripts.keys.dlq) == 1


# ── NACKed entries (graceful shutdown) ───────────────────────────────────────


async def test_nobody_owns_a_nacked_entry(scripts, redis):
    e = await deliver(redis, scripts, "w1", "j1")
    await redis.xnack(scripts.keys.ready, WORKER_GROUP, "SILENT", e)
    assert await scripts.ack(e, "w1", "j1", TENANT, CLS) is Outcome.NOT_OWNER
    assert await scripts.renew(e, "w1") is False


# ── bootstrap ────────────────────────────────────────────────────────────────


async def test_worker_group_bootstrap_is_idempotent(scripts, redis):
    from app.core.lua import ensure_worker_group

    await ensure_worker_group(redis, scripts.keys)  # already created by fixture
    groups = await redis.xinfo_groups(scripts.keys.ready)
    assert [g["name"] for g in groups] == [WORKER_GROUP]
