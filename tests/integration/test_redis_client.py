# tests/integration/test_redis_client.py
from redis.asyncio import Redis


async def test_redis_ping(redis: Redis):
    result = await redis.ping()  # type: ignore
    assert result is True


async def test_redis_set_and_get(redis: Redis):
    await redis.set("test:key", "hello")
    value = await redis.get("test:key")
    assert value == "hello"


async def test_redis_key_expiry(redis: Redis):
    await redis.set("test:expiry", "temporary", ex=1)
    value = await redis.get("test:expiry")
    assert value == "temporary"


async def test_redis_sorted_set(redis: Redis):
    key = "test:zset"
    await redis.zadd(key, {"req:1": 1000.0, "req:2": 2000.0, "req:3": 3000.0})
    count = await redis.zcard(key)
    assert count == 3
    await redis.zremrangebyscore(key, "-inf", 1999)
    count_after = await redis.zcard(key)
    assert count_after == 2


async def test_client_pins_resp2_reply_shapes(redis):
    """redis-py 8 would otherwise negotiate RESP3; v1 parsing and the v2
    scripts assume one reply shape (docs/spikes.md)."""
    info = await redis.execute_command("CLIENT", "INFO")
    assert "resp=2" in info.split()

    await redis.xgroup_create("shape:s", "g", id="0", mkstream=True)
    await redis.xadd("shape:s", {"k": "v"})
    reply = await redis.xreadgroup("g", "c", {"shape:s": ">"}, count=1)
    assert isinstance(reply, list)
    stream, entries = reply[0]
    assert stream == "shape:s" and entries[0][1] == {"k": "v"}
