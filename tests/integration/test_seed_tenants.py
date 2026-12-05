from sqlalchemy import func, select
from sqlalchemy.ext.asyncio import AsyncSession

from app.core.api_keys import hash_api_key
from app.models import Tenant
from app.scripts.seed_tenants import DEMO_TENANTS, seed


async def test_seed_creates_five_tenants_and_returns_their_keys(db: AsyncSession):
    created = await seed(db)

    assert [spec.name for spec, _ in created] == [t.name for t in DEMO_TENANTS]
    for spec, key in created:
        stored = await db.scalar(select(Tenant).where(Tenant.name == spec.name))
        assert stored is not None
        assert stored.api_key_hash == hash_api_key(key)
        assert key not in stored.api_key_hash  # only the hash is stored


async def test_seed_twice_creates_nothing_the_second_time(db: AsyncSession):
    first = await seed(db)
    hashes = set(await db.scalars(select(Tenant.api_key_hash)))

    second = await seed(db)

    assert len(first) == 5
    assert second == []
    assert await db.scalar(select(func.count()).select_from(Tenant)) == 5
    assert set(await db.scalars(select(Tenant.api_key_hash))) == hashes
