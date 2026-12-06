"""Outbox reads for the relay: order, locking, lag and cleanup."""

from datetime import UTC, datetime, timedelta

import pytest
from sqlalchemy import update
from sqlalchemy.ext.asyncio import AsyncEngine, AsyncSession, async_sessionmaker

from app.models import Job, JobClass, JobStatus, Outbox
from app.repositories import outbox_repo
from tests.integration.factories import add, make_job, make_tenant


@pytest.fixture
async def jobs(db: AsyncSession) -> list[Job]:
    tenant = make_tenant()
    await add(db, tenant)
    rows = [make_job(tenant, cost_units=i + 1) for i in range(4)]
    await add(db, *rows)
    for j in rows:
        await outbox_repo.add(db, j.id)
    await db.commit()
    return rows


async def test_fetch_returns_what_relay_push_needs_in_id_order(db, jobs):
    deadline = datetime.now(UTC) + timedelta(minutes=1)
    jobs[0].deadline_at = deadline
    jobs[0].job_class = JobClass.CRITICAL
    await db.commit()

    rows = await outbox_repo.fetch_unrelayed(db, limit=10)
    assert [r.job_id for r in rows] == [j.id for j in jobs]
    first = rows[0]
    assert (first.tenant_id, first.job_class, first.status, first.cost_units) == (
        jobs[0].tenant_id,
        JobClass.CRITICAL,
        JobStatus.QUEUED,
        1,
    )
    assert first.enqueued_ms == int(jobs[0].created_at.timestamp() * 1000)
    assert first.deadline_ms == int(deadline.timestamp() * 1000)
    assert rows[1].deadline_ms == 0


async def test_fetch_honours_the_limit(db, jobs):
    rows = await outbox_repo.fetch_unrelayed(db, limit=2)
    assert [r.job_id for r in rows] == [jobs[0].id, jobs[1].id]


async def test_relayed_rows_are_not_fetched_again(db, jobs):
    first = await outbox_repo.fetch_unrelayed(db, limit=2)
    await outbox_repo.mark_relayed(db, [r.outbox_id for r in first])
    await db.commit()
    rest = await outbox_repo.fetch_unrelayed(db, limit=10)
    assert [r.job_id for r in rest] == [jobs[2].id, jobs[3].id]


async def test_two_relays_never_fetch_the_same_row(engine: AsyncEngine, jobs):
    """SKIP LOCKED: relay B skips the rows relay A holds until A commits."""
    sessions = async_sessionmaker(engine, expire_on_commit=False)
    async with sessions() as a, sessions() as b:
        async with a.begin():
            got_a = await outbox_repo.fetch_unrelayed(a, limit=2)
            async with b.begin():
                got_b = await outbox_repo.fetch_unrelayed(b, limit=10)
            assert {r.job_id for r in got_a}.isdisjoint(r.job_id for r in got_b)
            assert len(got_a) + len(got_b) == len(jobs)
        # A ended without marking: its rows are available again.
        async with b.begin():
            again = await outbox_repo.fetch_unrelayed(b, limit=10)
        assert len(again) == len(jobs)


async def test_lag_is_zero_when_nothing_waits(db):
    assert await outbox_repo.oldest_unrelayed_age_s(db) == 0


async def test_lag_is_the_age_of_the_oldest_unrelayed_row(db, jobs):
    await db.execute(
        update(Outbox)
        .where(Outbox.job_id == jobs[0].id)
        .values(created_at=datetime.now(UTC) - timedelta(seconds=30))
    )
    await db.commit()
    assert 29 <= await outbox_repo.oldest_unrelayed_age_s(db) < 40

    rows = await outbox_repo.fetch_unrelayed(db, limit=10)
    await outbox_repo.mark_relayed(db, [r.outbox_id for r in rows])
    await db.commit()
    assert await outbox_repo.oldest_unrelayed_age_s(db) == 0


async def test_cleanup_deletes_only_old_relayed_rows(db, jobs):
    rows = await outbox_repo.fetch_unrelayed(db, limit=2)
    await outbox_repo.mark_relayed(db, [r.outbox_id for r in rows])
    await db.commit()

    an_hour_ago = datetime.now(UTC) - timedelta(hours=1)
    assert await outbox_repo.delete_relayed_before(db, an_hour_ago) == 0
    future = datetime.now(UTC) + timedelta(seconds=5)
    assert await outbox_repo.delete_relayed_before(db, future) == 2
    await db.commit()
    remaining = await outbox_repo.fetch_unrelayed(db, limit=10)
    assert len(remaining) == 2  # unrelayed rows are never deleted


async def test_mark_relayed_with_no_ids_is_a_no_op(db):
    await outbox_repo.mark_relayed(db, [])
