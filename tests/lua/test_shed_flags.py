"""publish(): shed flags carry the retry hint and expire (fail open)."""

from app.services.overload import ShedDecision, publish

INTERVAL = 10_000


def decision(normal: bool, high: bool, hint: int = 7_000) -> ShedDecision:
    shed = {"critical": False, "high": high, "normal": normal}
    return ShedDecision(
        sample_ms={"critical": None, "high": None, "normal": None},
        overloaded=shed,
        shed=shed,
        retry_after_ms={c: hint for c, on in shed.items() if on},
    )


async def test_shed_classes_get_a_flag_with_the_hint_and_a_ttl(scripts, redis):
    k = scripts.keys
    await publish(redis, k, decision(normal=True, high=True), INTERVAL)
    assert await redis.get(k.shed("normal")) == "7000"
    assert await redis.get(k.shed("high")) == "7000"
    assert 0 < await redis.pttl(k.shed("normal")) <= 2 * INTERVAL
    assert await redis.exists(k.shed("critical")) == 0


async def test_a_class_back_under_target_loses_its_flag(scripts, redis):
    k = scripts.keys
    await publish(redis, k, decision(normal=True, high=True), INTERVAL)
    await publish(redis, k, decision(normal=True, high=False), INTERVAL)
    assert await redis.exists(k.shed("high")) == 0
    assert await redis.exists(k.shed("normal")) == 1


async def test_a_dead_dispatcher_stops_shedding(scripts, redis):
    """No refresh: the flag is gone after two intervals."""
    k = scripts.keys
    await publish(redis, k, decision(normal=True, high=False), interval_ms=50)
    assert await redis.exists(k.shed("normal")) == 1
    import asyncio

    await asyncio.sleep(0.15)  # 3 intervals of 50 ms; Redis expiry is real time
    assert await redis.exists(k.shed("normal")) == 0
