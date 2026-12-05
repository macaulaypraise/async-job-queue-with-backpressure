from redis.asyncio import Redis
from redis.exceptions import ConnectionError as RedisConnectionError

from app.config import get_settings

settings = get_settings()

# Module-level client instance — created once, shared across the app.
# NOT instantiated here directly; created in the lifespan function in main.py
# and stored on app.state.redis so it can be properly closed on shutdown.
redis_client: Redis | None = None


async def create_redis_client() -> Redis:
    """
    Create and verify the Redis connection.
    Called once during app startup inside the lifespan function.
    """
    client = Redis.from_url(
        settings.redis_url,
        encoding="utf-8",
        decode_responses=True,  # returns strings instead of bytes
        # redis-py 8 speaks RESP3 by default but reshapes most replies back to
        # RESP2 form, unless protocol=3 is passed (then XREADGROUP returns a
        # dict), and silently falls back to RESP2 on servers without HELLO.
        # Pinning RESP2 gives one reply shape everywhere; nothing here needs
        # RESP3 (no client-side caching, no push messages). docs/spikes.md.
        protocol=2,
    )
    try:
        await client.ping()
    except RedisConnectionError as e:
        raise RuntimeError(f"Could not connect to Redis at {settings.redis_url}") from e

    return client


async def close_redis_client(client: Redis) -> None:
    """Called once during app shutdown to release the connection pool."""
    await client.aclose()
