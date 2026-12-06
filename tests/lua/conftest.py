"""Lua script tests: each script against a real Redis (the test database),
flushed before every test. No Postgres needed."""

from collections.abc import AsyncGenerator

import pytest
from redis.asyncio import Redis

from app.core.clock import FakeClock
from app.core.lua import Scripts, ensure_worker_group
from app.core.redis_client import close_redis_client, create_redis_client


@pytest.fixture(scope="session")
async def redis_session() -> AsyncGenerator[Redis]:
    client = await create_redis_client()
    yield client
    await close_redis_client(client)


@pytest.fixture
async def redis(redis_session: Redis) -> Redis:
    await redis_session.flushdb()
    return redis_session


@pytest.fixture
async def scripts(redis: Redis) -> Scripts:
    s = Scripts(redis)
    await ensure_worker_group(redis, s.keys)
    return s


@pytest.fixture
def clock() -> FakeClock:
    return FakeClock()
