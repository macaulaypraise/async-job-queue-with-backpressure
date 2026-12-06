"""Every guarded update, including the zero-row case (companion guide 5.4)."""

import asyncio
import uuid
from datetime import UTC, datetime, timedelta

import pytest
from sqlalchemy.ext.asyncio import AsyncEngine, AsyncSession, async_sessionmaker

from app.models import Job, JobStatus, Tenant
from app.repositories import job_repo
from tests.integration.factories import add, make_job, make_tenant

TERMINAL = [
    JobStatus.SUCCEEDED,
    JobStatus.DEAD,
    JobStatus.EXPIRED,
    JobStatus.CANCELLED,
]


@pytest.fixture
async def job(db: AsyncSession) -> Job:
    tenant = make_tenant()
    await add(db, tenant)
    j = make_job(tenant)
    await add(db, j)
    return j


async def reload(db: AsyncSession, j: Job) -> Job:
    await db.refresh(j)
    return j


async def set_status(db: AsyncSession, j: Job, status: JobStatus) -> None:
    j.status = status
    await db.commit()


async def running(db: AsyncSession, j: Job) -> int:
    attempt = await job_repo.claim(db, j.id)
    await db.commit()
    assert attempt is not None
    return attempt


# ── claim ────────────────────────────────────────────────────────────────────


async def test_claim_starts_a_queued_job_at_attempt_1(db, job):
    assert await job_repo.claim(db, job.id) == 1
    await db.commit()
    j = await reload(db, job)
    assert (j.status, j.attempt) == (JobStatus.RUNNING, 1)
    assert j.started_at is not None


async def test_reclaiming_a_running_job_moves_the_fence(db, job):
    await running(db, job)
    assert await job_repo.claim(db, job.id) == 2


@pytest.mark.parametrize("status", TERMINAL)
async def test_claim_of_a_terminal_job_matches_nothing(db, job, status):
    await set_status(db, job, status)
    assert await job_repo.claim(db, job.id) is None
    assert (await reload(db, job)).attempt == 0


async def test_claim_of_an_unknown_job_matches_nothing(db):
    assert await job_repo.claim(db, uuid.uuid4()) is None


async def test_an_expired_job_is_never_claimed(db, job):
    job.deadline_at = datetime.now(UTC) - timedelta(seconds=1)
    await db.commit()
    assert await job_repo.claim(db, job.id) is None
    assert (await reload(db, job)).status is JobStatus.QUEUED


async def test_a_job_before_its_deadline_is_claimed(db, job):
    job.deadline_at = datetime.now(UTC) + timedelta(minutes=5)
    await db.commit()
    assert await job_repo.claim(db, job.id) == 1


# ── complete ─────────────────────────────────────────────────────────────────


async def test_complete_records_the_result(db, job):
    attempt = await running(db, job)
    assert await job_repo.complete(db, job.id, attempt, {"ok": True}, 7)
    await db.commit()
    j = await reload(db, job)
    assert (j.status, j.result, j.cost_actual) == (JobStatus.SUCCEEDED, {"ok": True}, 7)
    assert j.finished_at is not None


async def test_complete_by_a_stale_attempt_matches_nothing(db, job):
    await running(db, job)
    await running(db, job)  # attempt 2 owns the job now
    assert not await job_repo.complete(db, job.id, 1, {"stale": True}, 1)
    j = await reload(db, job)
    assert (j.status, j.result) == (JobStatus.RUNNING, None)


async def test_complete_of_a_cancelled_job_matches_nothing(db, job):
    attempt = await running(db, job)
    assert await job_repo.cancel(db, job.id, job.tenant_id)
    assert not await job_repo.complete(db, job.id, attempt, {}, 1)


async def test_no_double_completion(engine: AsyncEngine, db, job):
    """Two workers hold attempts 1 and 2 and finish at the same moment.

    Each completes in its own transaction. The row lock serialises them and
    Postgres re-checks the WHERE clause after the wait, so exactly the
    current attempt wins, whichever order they arrive in.
    """
    await running(db, job)
    await running(db, job)
    sessions = async_sessionmaker(engine, expire_on_commit=False)

    async def finish(attempt: int) -> bool:
        async with sessions() as s, s.begin():
            return await job_repo.complete(s, job.id, attempt, {"by": attempt}, 1)

    results = await asyncio.gather(finish(1), finish(2))
    assert results == [False, True]
    j = await reload(db, job)
    assert (j.status, j.result) == (JobStatus.SUCCEEDED, {"by": 2})
    assert not await job_repo.complete(db, job.id, 2, {"again": True}, 1)


@pytest.mark.parametrize("round_", range(5))
async def test_complete_racing_a_reclaim_lets_exactly_one_through(
    engine: AsyncEngine, db, job, round_
):
    """Worker 1 finishes just as worker 2 reclaims the lease.

    Either the job ends SUCCEEDED and the reclaim matches nothing, or the
    reclaim moves the fence and the completion matches nothing. Never both.
    """
    attempt = await running(db, job)
    sessions = async_sessionmaker(engine, expire_on_commit=False)

    async def finish() -> bool:
        async with sessions() as s, s.begin():
            return await job_repo.complete(s, job.id, attempt, {}, 1)

    async def reclaim() -> int | None:
        async with sessions() as s, s.begin():
            return await job_repo.claim(s, job.id)

    done, new_attempt = await asyncio.gather(finish(), reclaim())
    j = await reload(db, job)
    if done:
        assert new_attempt is None
        assert (j.status, j.attempt) == (JobStatus.SUCCEEDED, attempt)
    else:
        assert new_attempt == attempt + 1
        assert (j.status, j.attempt) == (JobStatus.RUNNING, attempt + 1)


# ── requeue ──────────────────────────────────────────────────────────────────


async def test_requeue_returns_the_job_to_queued(db, job):
    attempt = await running(db, job)
    assert await job_repo.requeue(db, job.id, attempt, "timeout") == 1
    await db.commit()
    j = await reload(db, job)
    assert (j.status, j.retry_count, j.last_error) == (JobStatus.QUEUED, 1, "timeout")
    assert j.attempt == attempt  # the next claim moves the fence


async def test_requeue_by_a_stale_attempt_matches_nothing(db, job):
    await running(db, job)
    await running(db, job)
    assert await job_repo.requeue(db, job.id, 1, "late") is None
    assert (await reload(db, job)).retry_count == 0


# ── mark_dead ────────────────────────────────────────────────────────────────


async def test_mark_dead_is_terminal(db, job):
    attempt = await running(db, job)
    assert await job_repo.mark_dead(db, job.id, attempt, "retries_exhausted")
    await db.commit()
    j = await reload(db, job)
    assert (j.status, j.last_error) == (JobStatus.DEAD, "retries_exhausted")
    assert await job_repo.claim(db, job.id) is None


async def test_mark_dead_by_a_stale_attempt_matches_nothing(db, job):
    await running(db, job)
    await running(db, job)
    assert not await job_repo.mark_dead(db, job.id, 1, "poison")
    assert (await reload(db, job)).status is JobStatus.RUNNING


# ── expire ───────────────────────────────────────────────────────────────────


async def test_expire_moves_only_queued_jobs(db, job):
    started = make_job(await db.get(Tenant, job.tenant_id))
    await add(db, started)
    await running(db, started)

    moved = await job_repo.expire(db, [job.id, started.id, uuid.uuid4()])
    await db.commit()
    assert moved == [job.id]
    assert (await reload(db, job)).status is JobStatus.EXPIRED
    assert (await reload(db, started)).status is JobStatus.RUNNING


async def test_expire_of_already_moved_jobs_matches_nothing(db, job):
    await set_status(db, job, JobStatus.CANCELLED)
    assert await job_repo.expire(db, [job.id]) == []
    assert await job_repo.expire(db, []) == []


# ── cancel ───────────────────────────────────────────────────────────────────


@pytest.mark.parametrize("start_running", [False, True])
async def test_cancel_of_an_active_job(db, job, start_running):
    if start_running:
        await running(db, job)
    assert await job_repo.cancel(db, job.id, job.tenant_id)
    await db.commit()
    assert (await reload(db, job)).status is JobStatus.CANCELLED


async def test_another_tenant_cannot_cancel(db, job):
    assert not await job_repo.cancel(db, job.id, uuid.uuid4())
    assert (await reload(db, job)).status is JobStatus.QUEUED


@pytest.mark.parametrize("status", TERMINAL)
async def test_cancel_of_a_terminal_job_matches_nothing(db, job, status):
    await set_status(db, job, status)
    assert not await job_repo.cancel(db, job.id, job.tenant_id)


# ── failures ─────────────────────────────────────────────────────────────────


async def test_failures_count_distinct_workers_and_keep_attempt_order(db, job):
    assert await job_repo.distinct_failed_workers(db, job.id) == 0
    for attempt, worker in [(2, "w2"), (1, "w1"), (3, "w1")]:
        await job_repo.record_failure(db, job.id, attempt, worker, f"e{attempt}")
    await db.commit()
    assert await job_repo.distinct_failed_workers(db, job.id) == 2
    chain = await job_repo.failure_chain(db, job.id)
    assert [(f["attempt"], f["worker_id"], f["error"]) for f in chain] == [
        (1, "w1", "e1"),
        (2, "w2", "e2"),
        (3, "w1", "e3"),
    ]
