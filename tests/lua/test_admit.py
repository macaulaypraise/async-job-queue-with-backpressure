from redis.asyncio import Redis

from app.core.clock import FakeClock
from app.core.lua import Scripts

T = "tenant-1"
LIMITS = {"rate": 1.0, "burst": 10, "backlog_cap": 3}  # 1 cost unit per second


async def tokens(redis: Redis, scripts: Scripts) -> float:
    return float(await redis.hget(scripts.keys.bucket(T), "tokens"))


async def test_a_new_tenant_starts_with_a_full_bucket(scripts, redis, clock):
    r = await scripts.admit(T, "normal", 4, clock.now_ms(), **LIMITS)
    assert r.allowed
    assert await tokens(redis, scripts) == 6


async def test_empty_bucket_rejects_with_time_until_enough_tokens(scripts, clock):
    now = clock.now_ms()
    assert (await scripts.admit(T, "normal", 4, now, **LIMITS)).allowed  # 6 left
    assert (await scripts.admit(T, "normal", 4, now, **LIMITS)).allowed  # 2 left
    r = await scripts.admit(T, "normal", 4, now, **LIMITS)
    assert (r.allowed, r.reason, r.retry_after_ms) == (False, "quota", 2000)


async def test_bucket_refills_with_time_up_to_burst(scripts, redis, clock):
    for _ in range(2):
        await scripts.admit(T, "normal", 4, clock.now_ms(), **LIMITS)  # 2 left
    clock.advance(2000)  # +2
    assert (
        await scripts.admit(T, "normal", 4, clock.now_ms(), **LIMITS)
    ).allowed  # 0 left
    clock.advance(3_600_000)
    assert (await scripts.admit(T, "normal", 1, clock.now_ms(), **LIMITS)).allowed
    assert await tokens(redis, scripts) == 9  # capped at 10, minus 1


async def test_backlog_cap_rejects_without_charging(scripts, redis, clock):
    for cls in ("critical", "high", "normal"):
        await redis.rpush(scripts.keys.backlog(cls, T), "x")  # 3 queued = cap
    r = await scripts.admit(T, "normal", 4, clock.now_ms(), **LIMITS)
    assert (r.allowed, r.reason) == (False, "backlog")
    assert await redis.exists(scripts.keys.bucket(T)) == 0  # nothing charged


async def test_quota_is_checked_before_backlog(scripts, redis, clock):
    """Both limits exceeded: the tenant gets 'quota' and a real retry time."""
    assert (
        await scripts.admit(T, "normal", 10, clock.now_ms(), **LIMITS)
    ).allowed  # empty
    for _ in range(3):
        await redis.rpush(scripts.keys.backlog("normal", T), "x")  # at cap
    r = await scripts.admit(T, "normal", 4, clock.now_ms(), **LIMITS)
    assert (r.allowed, r.reason, r.retry_after_ms) == (False, "quota", 4000)


async def test_cost_above_burst_can_never_be_admitted(scripts, clock):
    r = await scripts.admit(T, "normal", 11, clock.now_ms(), **LIMITS)
    assert (r.allowed, r.reason) == (False, "too_large")


async def test_a_clock_behind_the_bucket_refills_nothing(scripts, redis, clock):
    await scripts.admit(T, "normal", 8, clock.now_ms(), **LIMITS)  # 2 left at t
    r = await scripts.admit(T, "normal", 4, clock.now_ms() - 5000, **LIMITS)
    assert (r.allowed, r.reason) == (False, "quota")
    assert await tokens(redis, scripts) == 2


async def test_bucket_key_expires_once_it_would_be_full(scripts, redis, clock):
    await scripts.admit(T, "normal", 1, clock.now_ms(), **LIMITS)
    ttl = await redis.pttl(scripts.keys.bucket(T))
    assert 0 < ttl <= 11_000  # burst / rate + 1 s


async def test_tenants_have_separate_buckets(scripts, clock):
    now = clock.now_ms()
    await scripts.admit("a", "normal", 10, now, **LIMITS)
    assert (await scripts.admit("b", "normal", 10, now, **LIMITS)).allowed


async def test_fake_clock_drives_the_script(scripts):
    clock = FakeClock(start_ms=0)
    await scripts.admit(T, "normal", 10, clock.now_ms(), **LIMITS)
    clock.advance(999)
    assert not (await scripts.admit(T, "normal", 1, clock.now_ms(), **LIMITS)).allowed
    clock.advance(1)
    assert (await scripts.admit(T, "normal", 1, clock.now_ms(), **LIMITS)).allowed
