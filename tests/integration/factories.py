"""Row builders shared by the integration tests."""

import uuid

from sqlalchemy.ext.asyncio import AsyncSession

from app.models import Job, JobClass, Tenant


def make_tenant(name: str = "t") -> Tenant:
    return Tenant(
        name=f"{name}-{uuid.uuid4().hex[:6]}",
        api_key_hash=uuid.uuid4().hex + uuid.uuid4().hex,
        tier="standard",
        weight=1,
        rate=50.0,
        burst=100,
        backlog_cap=5000,
        max_inflight=20,
    )


def make_job(tenant: Tenant, **overrides) -> Job:
    fields = {
        "tenant_id": tenant.id,
        "type": "noop",
        "job_class": JobClass.NORMAL,
        "payload": {},
        "max_retries": 5,
    }
    fields.update(overrides)
    return Job(**fields)


async def add(db: AsyncSession, *rows) -> None:
    db.add_all(rows)
    await db.commit()
