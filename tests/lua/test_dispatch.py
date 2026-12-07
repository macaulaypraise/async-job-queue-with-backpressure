"""dispatch.lua scenarios. The property test covers agreement with DrrModel;
these pin what workers and the dispatcher read from Redis."""

from redis.asyncio import Redis

from app.core.lua import BacklogEntry, Scripts
from app.services.fair_scheduler import (
    BATCH,
    IDLE,
    READY_FULL,
    Dispatched,
    DispatchParams,
    Expired,
)

NOW = 1_700_000_100_000


def params(**over) -> DispatchParams:
    base = {
        "ready_bound": 8,
        "batch": 64,
        "tenant_quantum": 10,
        "class_credit": {"critical": 60, "high": 30, "normal": 10},
        "default_weight": 1,
        "default_max_inflight": 20,
    }
    base.update(over)
    return DispatchParams(**base)


async def push(s: Scripts, tenant, job_class, job_id, cost=1, enq=NOW - 1500, dl=0):
    await s.relay_push(tenant, job_class, BacklogEntry(job_id, cost, enq, dl))


async def test_an_empty_system_dispatches_nothing(scripts):
    out = await scripts.dispatch(NOW, params())
    assert (out.dispatched, out.expired, out.stop) == ([], [], IDLE)


async def test_dispatched_entry_carries_what_the_worker_needs(scripts, redis: Redis):
    await push(scripts, "t1", "high", "j1", cost=3, dl=NOW + 60_000)
    out = await scripts.dispatch(NOW, params())
    assert out.dispatched == [Dispatched("j1", "t1", "high", 3, 1500)]
    [(_, fields)] = await redis.xrange(scripts.keys.ready)
    assert fields == {
        "job_id": "j1",
        "tenant": "t1",
        "class": "high",
        "cost": "3",
        "enqueued_ms": str(NOW - 1500),
        "deadline_ms": str(NOW + 60_000),
    }
    assert await redis.hget(scripts.keys.inflight, "t1") == "1"
    assert await redis.sismember(scripts.keys.live, "j1")  # still held: in ready


async def test_ready_bound_stops_the_call_and_the_next_call_resumes(scripts, redis):
    for i in range(5):
        await push(scripts, "t1", "normal", f"j{i}")
    out = await scripts.dispatch(NOW, params(ready_bound=2))
    assert (len(out.dispatched), out.stop) == (2, READY_FULL)
    assert await redis.xlen(scripts.keys.ready) == 2
    out = await scripts.dispatch(NOW, params(ready_bound=2))
    assert out.dispatched == []  # nothing acked yet: still full
    assert await redis.hgetall(scripts.keys.classturn) == {
        "cur": "normal",
        "credited": "1",
    }


async def test_batch_bounds_one_call(scripts):
    for i in range(5):
        await push(scripts, "t1", "normal", f"j{i}")
    out = await scripts.dispatch(NOW, params(batch=3))
    assert (len(out.dispatched), out.stop) == (3, BATCH)


async def test_expired_jobs_leave_redis_and_cost_nothing(scripts, redis):
    k = scripts.keys
    await push(scripts, "t1", "normal", "late", cost=5, dl=NOW)
    await push(scripts, "t1", "normal", "ok", cost=2)
    out = await scripts.dispatch(NOW, params())
    assert out.expired == [Expired("late", "t1", "normal")]
    assert [d.job_id for d in out.dispatched] == ["ok"]
    assert not await redis.sismember(k.live, "late")
    # Backlog emptied: the tenant left the ring and set with no credit kept.
    assert await redis.llen(k.active("normal")) == 0
    assert not await redis.sismember(k.activeset("normal"), "t1")
    assert await redis.hget(k.deficit("normal"), "t1") is None


async def test_tenant_config_sets_weight_and_cap(scripts, redis):
    await redis.hset(
        scripts.keys.tenantcfg("t1"), mapping={"weight": 3, "max_inflight": 2}
    )
    for i in range(5):
        await push(scripts, "t1", "critical", f"j{i}")
    out = await scripts.dispatch(NOW, params())
    assert len(out.dispatched) == 2  # capped at 2 in flight
    # Credited 10 x 3, paid 2, and the turn ended at the cap.
    assert await redis.hget(scripts.keys.deficit("critical"), "t1") == "28"


async def test_sojourn_is_never_negative(scripts):
    await push(scripts, "t1", "normal", "j1", enq=NOW + 5)  # clock skew
    out = await scripts.dispatch(NOW, params())
    assert out.dispatched[0].sojourn_ms == 0


async def test_refill_uses_the_clock(scripts, clock):
    from app.services.fair_scheduler import refill

    await push(scripts, "t1", "normal", "j1", enq=clock.now_ms())
    clock.advance(250)
    out = await refill(scripts, clock, params())
    assert out.dispatched[0].sojourn_ms == 250
