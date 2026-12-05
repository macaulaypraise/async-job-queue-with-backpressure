"""
Seed five demo tenants and print their API keys once.

    make seed        # inside the running stack
    uv run python -m app.scripts.seed_tenants

Idempotent by tenant name: a second run creates nothing and prints no keys,
because only a key's hash is stored. To issue a new key, delete the tenant
(it must have no jobs) and seed again.
"""

import asyncio
from dataclasses import dataclass

from sqlalchemy.dialects.postgresql import insert
from sqlalchemy.ext.asyncio import AsyncSession

from app.core.api_keys import generate_api_key, hash_api_key
from app.models import Tenant


@dataclass(frozen=True)
class TenantSpec:
    name: str
    tier: str
    weight: int
    rate: float  # cost units per second
    burst: int  # cost units
    backlog_cap: int
    max_inflight: int


# A is the small free-tier tenant used as the noisy neighbour in demos;
# B to E step up in weight and quota.
DEMO_TENANTS: tuple[TenantSpec, ...] = (
    TenantSpec("tenant-a", "free", 1, 20.0, 100, 2000, 10),
    TenantSpec("tenant-b", "standard", 1, 50.0, 100, 5000, 20),
    TenantSpec("tenant-c", "standard", 2, 50.0, 200, 5000, 20),
    TenantSpec("tenant-d", "pro", 2, 100.0, 200, 10000, 40),
    TenantSpec("tenant-e", "enterprise", 4, 200.0, 400, 20000, 80),
)


async def seed(session: AsyncSession) -> list[tuple[TenantSpec, str]]:
    """Insert missing demo tenants. Returns (spec, plain key) for new ones only."""
    created: list[tuple[TenantSpec, str]] = []
    for spec in DEMO_TENANTS:
        key = generate_api_key()
        stmt = (
            insert(Tenant)
            .values(
                name=spec.name,
                api_key_hash=hash_api_key(key),
                tier=spec.tier,
                weight=spec.weight,
                rate=spec.rate,
                burst=spec.burst,
                backlog_cap=spec.backlog_cap,
                max_inflight=spec.max_inflight,
            )
            .on_conflict_do_nothing(index_elements=[Tenant.name])
            .returning(Tenant.id)
        )
        if (await session.execute(stmt)).scalar_one_or_none() is not None:
            created.append((spec, key))
    await session.commit()
    return created


async def _main() -> None:
    from sqlalchemy.ext.asyncio import async_sessionmaker, create_async_engine

    from app.config import get_settings

    # Own engine without SQL echo: the app engine echoes in development, which
    # would print every INSERT (with its key hash) above the table of keys.
    engine = create_async_engine(get_settings().database_url, echo=False)
    try:
        async with async_sessionmaker(engine)() as session:
            created = await seed(session)
    finally:
        await engine.dispose()

    existing = len(DEMO_TENANTS) - len(created)
    if not created:
        print(f"All {existing} demo tenants already exist; no keys to show.")
        return
    print("API keys are shown once. Only their SHA-256 is stored.\n")
    print(f"{'tenant':<10} {'tier':<11} {'weight':>6}  api key")
    for spec, key in created:
        print(f"{spec.name:<10} {spec.tier:<11} {spec.weight:>6}  {key}")
    if existing:
        print(f"\n{existing} tenant(s) already existed and were left unchanged.")


if __name__ == "__main__":
    asyncio.run(_main())
