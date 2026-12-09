"""Fenced job state transitions (companion guide 5.4).

`attempt` is the fencing token: claim increments it and returns it, and
complete / requeue / mark_dead match it. A zero-row result is normal, not an
error: it tells the caller another worker or the reconciler got there first.
Callers own the transaction; nothing here commits.
"""

from __future__ import annotations

import uuid
from collections.abc import Sequence
from typing import Any

from sqlalchemy import ColumnElement, func, select, update
from sqlalchemy.ext.asyncio import AsyncSession

from app.models import Job, JobFailure, JobStatus

_ACTIVE = (JobStatus.QUEUED, JobStatus.RUNNING)


def _fenced(job_id: uuid.UUID, attempt: int) -> tuple[ColumnElement[bool], ...]:
    """The fence: this job, still running, and still at the caller's attempt."""
    return (Job.id == job_id, Job.attempt == attempt, Job.status == JobStatus.RUNNING)


async def get(db: AsyncSession, job_id: uuid.UUID) -> Job | None:
    return await db.get(Job, job_id)


async def get_by_idempotency_key(
    db: AsyncSession, tenant_id: uuid.UUID, key: str
) -> Job | None:
    stmt = select(Job).where(Job.tenant_id == tenant_id, Job.idempotency_key == key)
    return (await db.execute(stmt)).scalar_one_or_none()


async def claim(db: AsyncSession, job_id: uuid.UUID) -> int | None:
    """QUEUED or RUNNING -> RUNNING with attempt + 1. Returns the new attempt.

    RUNNING is allowed because a lease reclaim re-claims a running job; the
    previous owner's attempt stops matching. A job past its deadline is not
    claimed (an expired job never starts). None: ack the entry and skip it.
    """
    stmt = (
        update(Job)
        .where(
            Job.id == job_id,
            Job.status.in_(_ACTIVE),
            (Job.deadline_at.is_(None)) | (Job.deadline_at > func.now()),
        )
        .values(
            status=JobStatus.RUNNING,
            attempt=Job.attempt + 1,
            started_at=func.now(),
        )
        .returning(Job.attempt)
    )
    return (await db.execute(stmt)).scalar_one_or_none()


async def complete(
    db: AsyncSession,
    job_id: uuid.UUID,
    attempt: int,
    result: dict[str, Any] | None,
    cost_actual: int | None,
) -> bool:
    """RUNNING at this attempt -> SUCCEEDED. False: a newer attempt exists."""
    stmt = (
        update(Job)
        .where(
            Job.id == job_id, Job.attempt == attempt, Job.status == JobStatus.RUNNING
        )
        .values(
            status=JobStatus.SUCCEEDED,
            result=result,
            cost_actual=cost_actual,
            finished_at=func.now(),
        )
        .returning(Job.id)
    )
    return (await db.execute(stmt)).first() is not None


async def requeue(
    db: AsyncSession, job_id: uuid.UUID, attempt: int, error: str
) -> int | None:
    """RUNNING at this attempt -> QUEUED, retry_count + 1. Returns retry_count."""
    stmt = (
        update(Job)
        .where(
            Job.id == job_id, Job.attempt == attempt, Job.status == JobStatus.RUNNING
        )
        .values(
            status=JobStatus.QUEUED,
            retry_count=Job.retry_count + 1,
            last_error=error,
        )
        .returning(Job.retry_count)
    )
    return (await db.execute(stmt)).scalar_one_or_none()


async def mark_dead(
    db: AsyncSession, job_id: uuid.UUID, attempt: int, reason: str
) -> bool:
    """RUNNING at this attempt -> DEAD. False: a newer attempt exists."""
    stmt = (
        update(Job)
        .where(
            Job.id == job_id, Job.attempt == attempt, Job.status == JobStatus.RUNNING
        )
        .values(status=JobStatus.DEAD, last_error=reason, finished_at=func.now())
        .returning(Job.id)
    )
    return (await db.execute(stmt)).first() is not None


async def expire(db: AsyncSession, job_ids: Sequence[uuid.UUID]) -> list[uuid.UUID]:
    """QUEUED -> EXPIRED. Returns the ids that actually moved."""
    if not job_ids:
        return []
    stmt = (
        update(Job)
        .where(Job.id.in_(job_ids), Job.status == JobStatus.QUEUED)
        .values(status=JobStatus.EXPIRED, finished_at=func.now())
        .returning(Job.id)
    )
    return list((await db.execute(stmt)).scalars())


async def cancel(db: AsyncSession, job_id: uuid.UUID, tenant_id: uuid.UUID) -> bool:
    """QUEUED or RUNNING -> CANCELLED, only for the owning tenant.

    A running job keeps running; its complete then matches zero rows.
    """
    stmt = (
        update(Job)
        .where(Job.id == job_id, Job.tenant_id == tenant_id, Job.status.in_(_ACTIVE))
        .values(status=JobStatus.CANCELLED, finished_at=func.now())
        .returning(Job.id)
    )
    return (await db.execute(stmt)).first() is not None


async def record_failure(
    db: AsyncSession, job_id: uuid.UUID, attempt: int, worker_id: str, error: str
) -> None:
    db.add(JobFailure(job_id=job_id, attempt=attempt, worker_id=worker_id, error=error))
    await db.flush()


async def distinct_failed_workers(db: AsyncSession, job_id: uuid.UUID) -> int:
    """Failures on this many different workers; 3 or more marks a poison job."""
    stmt = select(func.count(func.distinct(JobFailure.worker_id))).where(
        JobFailure.job_id == job_id
    )
    return int((await db.execute(stmt)).scalar_one())


async def failure_chain(db: AsyncSession, job_id: uuid.UUID) -> list[dict[str, Any]]:
    """The failures in attempt order, as the DLQ entry carries them."""
    stmt = (
        select(JobFailure)
        .where(JobFailure.job_id == job_id)
        .order_by(JobFailure.attempt, JobFailure.id)
    )
    return [
        {
            "attempt": f.attempt,
            "worker_id": f.worker_id,
            "error": f.error,
            "at": f.created_at.isoformat(),
        }
        for f in (await db.execute(stmt)).scalars()
    ]
