"""Tenant lookup and limit changes."""

from __future__ import annotations

import uuid

from sqlalchemy import select, update
from sqlalchemy.ext.asyncio import AsyncSession

from app.models import Tenant

LIMIT_FIELDS = frozenset({"weight", "rate", "burst", "backlog_cap", "max_inflight"})


async def get(db: AsyncSession, tenant_id: uuid.UUID) -> Tenant | None:
    return await db.get(Tenant, tenant_id)


async def get_by_api_key_hash(db: AsyncSession, key_hash: str) -> Tenant | None:
    stmt = select(Tenant).where(Tenant.api_key_hash == key_hash)
    return (await db.execute(stmt)).scalar_one_or_none()


async def list_all(db: AsyncSession) -> list[Tenant]:
    return list((await db.execute(select(Tenant).order_by(Tenant.name))).scalars())


async def update_limits(
    db: AsyncSession, tenant_id: uuid.UUID, **limits: float
) -> Tenant | None:
    """Change weight and quotas. Unknown fields are a programming error."""
    unknown = set(limits) - LIMIT_FIELDS
    if unknown:
        raise ValueError(f"not a tenant limit: {sorted(unknown)}")
    if not limits:
        return await get(db, tenant_id)
    stmt = (
        update(Tenant)
        .where(Tenant.id == tenant_id)
        .values(**limits)
        .returning(Tenant)
        .execution_options(populate_existing=True)
    )
    return (await db.execute(stmt)).scalar_one_or_none()
