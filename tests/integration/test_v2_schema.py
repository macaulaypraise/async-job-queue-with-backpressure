"""The v2 schema enforces what later stages rely on, at the database level."""

import uuid

import pytest
from sqlalchemy import delete, func, select, update
from sqlalchemy.exc import IntegrityError
from sqlalchemy.ext.asyncio import AsyncSession

from app.models import (
    Job,
    JobClass,
    JobFailure,
    JobStatus,
    Outbox,
    SideEffect,
    Tenant,
)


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


async def test_job_defaults(db: AsyncSession):
    tenant = make_tenant()
    await add(db, tenant)
    job = make_job(tenant)
    await add(db, job)
    await db.refresh(job)

    assert job.status == JobStatus.QUEUED
    assert job.attempt == 0
    assert job.retry_count == 0
    assert job.cost_units == 1
    assert job.created_at is not None and job.updated_at is not None


async def test_status_and_class_are_native_enums(db: AsyncSession):
    tenant = make_tenant()
    await add(db, tenant)
    job = make_job(tenant, job_class=JobClass.CRITICAL, status=JobStatus.RUNNING)
    await add(db, job)

    raw = await db.execute(
        select(func.pg_typeof(Job.status), func.pg_typeof(Job.job_class))
    )
    assert tuple(map(str, raw.one())) == ("job_status", "job_class")


async def test_idempotency_key_is_unique_per_tenant(db: AsyncSession):
    a, b = make_tenant("a"), make_tenant("b")
    await add(db, a, b)
    await add(db, make_job(a, idempotency_key="k1"), make_job(b, idempotency_key="k1"))

    with pytest.raises(IntegrityError):
        await add(db, make_job(a, idempotency_key="k1"))


async def test_jobs_without_a_key_never_clash(db: AsyncSession):
    tenant = make_tenant()
    await add(db, tenant)
    await add(db, make_job(tenant), make_job(tenant))  # both NULL keys


async def test_side_effect_is_recorded_once_per_job(db: AsyncSession):
    tenant = make_tenant()
    await add(db, tenant)
    job = make_job(tenant)
    await add(db, job)
    await add(db, SideEffect(job_id=job.id, kind="email"))

    with pytest.raises(IntegrityError):
        await add(db, SideEffect(job_id=job.id, kind="email"))


@pytest.mark.parametrize(
    "overrides",
    [{"cost_units": 0}, {"attempt": -1}, {"retry_count": -1}, {"cost_actual": -1}],
)
async def test_job_check_constraints(db: AsyncSession, overrides):
    tenant = make_tenant()
    await add(db, tenant)
    with pytest.raises(IntegrityError):
        await add(db, make_job(tenant, **overrides))


async def test_tenant_check_constraints(db: AsyncSession):
    tenant = make_tenant()
    tenant.weight = 0
    with pytest.raises(IntegrityError):
        await add(db, tenant)


async def test_deleting_a_job_cascades_to_its_rows(db: AsyncSession):
    tenant = make_tenant()
    await add(db, tenant)
    job = make_job(tenant)
    await add(db, job)
    await add(
        db,
        Outbox(job_id=job.id),
        JobFailure(job_id=job.id, attempt=1, worker_id="w1", error="boom"),
        SideEffect(job_id=job.id, kind="email"),
    )

    await db.execute(delete(Job).where(Job.id == job.id))
    await db.commit()

    for model in (Outbox, JobFailure, SideEffect):
        count = await db.scalar(select(func.count()).select_from(model))
        assert count == 0, model.__name__


async def test_a_tenant_with_jobs_cannot_be_deleted(db: AsyncSession):
    tenant = make_tenant()
    await add(db, tenant)
    await add(db, make_job(tenant))

    with pytest.raises(IntegrityError):
        await db.execute(delete(Tenant).where(Tenant.id == tenant.id))
        await db.commit()


async def test_guarded_update_moves_updated_at(db: AsyncSession):
    """The reconciler finds stuck jobs by updated_at; Core updates must set it."""
    tenant = make_tenant()
    await add(db, tenant)
    job = make_job(tenant)
    await add(db, job)
    before = job.updated_at

    result = await db.execute(
        update(Job)
        .where(Job.id == job.id, Job.status == JobStatus.QUEUED)
        .values(status=JobStatus.RUNNING, attempt=Job.attempt + 1)
        .returning(Job.attempt, Job.updated_at)
    )
    attempt, after = result.one()
    await db.commit()

    assert attempt == 1
    assert after > before


async def test_outbox_ids_increase(db: AsyncSession):
    tenant = make_tenant()
    await add(db, tenant)
    jobs = [make_job(tenant) for _ in range(3)]
    await add(db, *jobs)
    await add(db, *(Outbox(job_id=j.id) for j in jobs))

    ids = (await db.scalars(select(Outbox.id).order_by(Outbox.id))).all()
    assert ids == sorted(ids) and len(set(ids)) == 3
