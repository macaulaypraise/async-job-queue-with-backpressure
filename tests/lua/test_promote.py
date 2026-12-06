from app.core.lua import BacklogEntry, DelayedMember


def member(job_id: str, tenant: str = "t1", cls: str = "high") -> DelayedMember:
    return DelayedMember(
        cls, tenant, BacklogEntry(job_id, cost=3, enqueued_ms=1, deadline_ms=9)
    )


async def test_due_retries_move_back_to_their_backlog(scripts, redis):
    k = scripts.keys
    await redis.zadd(
        k.delayed, {member("due").encode(): 1000, member("later").encode(): 5000}
    )

    assert await scripts.promote(now_ms=2000, batch=10) == 1

    backlog = await redis.lrange(k.backlog("high", "t1"), 0, -1)
    assert [BacklogEntry.decode(e) for e in backlog] == [
        # enqueue time becomes the due time; cost and deadline are kept
        BacklogEntry("due", cost=3, enqueued_ms=1000, deadline_ms=9)
    ]
    assert await redis.zrange(k.delayed, 0, -1) == [member("later").encode()]
    assert await redis.lrange(k.active("high"), 0, -1) == ["t1"]


async def test_nothing_due_moves_nothing(scripts, redis):
    await redis.zadd(scripts.keys.delayed, {member("later").encode(): 5000})
    assert await scripts.promote(now_ms=4999, batch=10) == 0


async def test_batch_bounds_one_call(scripts, redis):
    k = scripts.keys
    await redis.zadd(k.delayed, {member(f"j{i}").encode(): i for i in range(5)})
    assert await scripts.promote(now_ms=100, batch=2) == 2
    assert await redis.zcard(k.delayed) == 3


async def test_a_tenant_already_in_the_ring_is_not_added_twice(scripts, redis):
    k = scripts.keys
    await scripts.relay_push("t1", "high", BacklogEntry("fresh", 1, 1))
    await redis.zadd(k.delayed, {member("retry").encode(): 1})
    await scripts.promote(now_ms=10, batch=10)
    assert await redis.lrange(k.active("high"), 0, -1) == ["t1"]


async def test_malformed_member_goes_to_the_dlq_not_lost(scripts, redis):
    k = scripts.keys
    await redis.zadd(k.delayed, {"not-a-member": 1})
    assert await scripts.promote(now_ms=10, batch=10) == 0
    assert await redis.zcard(k.delayed) == 0
    [(_, fields)] = await redis.xrange(k.dlq)
    assert fields == {"reason": "malformed_delayed_member", "member": "not-a-member"}
