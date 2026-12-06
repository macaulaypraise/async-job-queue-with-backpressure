from app.core.lua import BacklogEntry


def entry(job_id: str) -> BacklogEntry:
    return BacklogEntry(job_id=job_id, cost=1, enqueued_ms=1000)


async def test_push_adds_to_backlog_live_and_ring(scripts, redis):
    k = scripts.keys
    assert await scripts.relay_push("t1", "normal", entry("j1")) is True
    assert await redis.lrange(k.backlog("normal", "t1"), 0, -1) == [
        entry("j1").encode()
    ]
    assert await redis.sismember(k.live, "j1")
    assert await redis.lrange(k.active("normal"), 0, -1) == ["t1"]


async def test_same_job_twice_is_pushed_once(scripts, redis):
    """The Stage 5 manual check: push one id twice, backlog length 1."""
    assert await scripts.relay_push("t1", "normal", entry("j1")) is True
    assert await scripts.relay_push("t1", "normal", entry("j1")) is False
    assert await redis.llen(scripts.keys.backlog("normal", "t1")) == 1


async def test_a_tenant_joins_the_ring_once(scripts, redis):
    k = scripts.keys
    for j in ("j1", "j2", "j3"):
        await scripts.relay_push("t1", "normal", entry(j))
    await scripts.relay_push("t2", "normal", entry("j4"))
    assert await redis.lrange(k.active("normal"), 0, -1) == ["t1", "t2"]
    assert await redis.smembers(k.activeset("normal")) == {"t1", "t2"}
    assert await redis.llen(k.backlog("normal", "t1")) == 3


async def test_classes_have_separate_rings(scripts, redis):
    k = scripts.keys
    await scripts.relay_push("t1", "critical", entry("j1"))
    await scripts.relay_push("t1", "normal", entry("j2"))
    assert await redis.lrange(k.active("critical"), 0, -1) == ["t1"]
    assert await redis.lrange(k.active("normal"), 0, -1) == ["t1"]
