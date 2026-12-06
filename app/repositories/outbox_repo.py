"""Outbox rows: written with the job, read by the relay.

fetch_unrelayed locks rows with FOR UPDATE SKIP LOCKED, so two relays never
push the same row at the same moment; relay_push.lua dedupes the rare repeat
after a crash. The caller pushes, calls mark_relayed, then commits.
"""

from __future__ import annotations

import uuid
from dataclasses import dataclass
from datetime import datetime

from sqlalchemy import delete, func, select, update
from sqlalchemy.ext.asyncio import AsyncSession

from app.models import Job, JobClass, JobStatus, Outbox


@dataclass(frozen=True)
class RelayRow:
    """Everything relay_push needs, so the relay makes no second query."""

    outbox_id: int
    job_id: uuid.UUID
    tenant_id: uuid.UUID
    job_class: JobClass
    status: JobStatus
    cost_units: int
    created_at: datetime
    deadline_at: datetime | None

    @property
    def enqueued_ms(self) -> int:
        return int(self.created_at.timestamp() * 1000)

    @property
    def deadline_ms(self) -> int:
        return int(self.deadline_at.timestamp() * 1000) if self.deadline_at else 0


async def add(db: AsyncSession, job_id: uuid.UUID) -> int:
    row = Outbox(job_id=job_id)
    db.add(row)
    await db.flush()
    return row.id


async def fetch_unrelayed(db: AsyncSession, limit: int) -> list[RelayRow]:
    stmt = (
        select(
            Outbox.id,
            Job.id,
            Job.tenant_id,
            Job.job_class,
            Job.status,
            Job.cost_units,
            Job.created_at,
            Job.deadline_at,
        )
        .join(Job, Job.id == Outbox.job_id)
        .where(Outbox.relayed_at.is_(None))
        .order_by(Outbox.id)
        .limit(limit)
        .with_for_update(of=Outbox, skip_locked=True)
    )
    return [RelayRow(*r) for r in (await db.execute(stmt)).all()]


async def mark_relayed(db: AsyncSession, outbox_ids: list[int]) -> None:
    if outbox_ids:
        await db.execute(
            update(Outbox)
            .where(Outbox.id.in_(outbox_ids))
            .values(relayed_at=func.now())
        )


async def delete_relayed_before(db: AsyncSession, cutoff: datetime) -> int:
    """Housekeeping. Unrelayed rows are never deleted."""
    result = await db.execute(
        delete(Outbox)
        .where(Outbox.relayed_at.is_not(None), Outbox.relayed_at < cutoff)
        .returning(Outbox.id)
    )
    return len(result.all())


async def oldest_unrelayed_age_s(db: AsyncSession) -> float:
    """Outbox lag for the metric: 0 when nothing is waiting."""
    stmt = select(
        func.coalesce(
            func.extract("epoch", func.now() - func.min(Outbox.created_at)), 0
        )
    ).where(Outbox.relayed_at.is_(None))
    return float((await db.execute(stmt)).scalar_one())
