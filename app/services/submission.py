"""Idempotent, transactional submit (DESIGN.md D5; companion guide Stage 6).

Order matters:
1. A request with an Idempotency-Key that matches an existing job of the
   same tenant is a replay: return that job and charge nothing. This comes
   before admission, so a replay never pays quota and is answered even
   while the tenant is over quota or the class is shed.
2. Admission (quota, backlog cap, shed flag) charges the tenant.
3. One transaction inserts the job as QUEUED and its outbox row. The relay
   pushes it to Redis later; a crash between the two writes is impossible.
4. Two concurrent submits with the same new key both pass step 1; the
   unique index lets one insert win. The loser reads the winner's row and
   returns it as a replay. It was charged in step 2: a rare double charge
   accepted to keep admission a single atomic script.

The payload of a replay is not compared with the original's; the API may
want to reject a key reused with a different body (Stage 7).
"""

from __future__ import annotations

import random
import uuid
from dataclasses import dataclass
from datetime import datetime
from typing import TYPE_CHECKING, Any

import structlog
from sqlalchemy.exc import IntegrityError
from sqlalchemy.ext.asyncio import AsyncSession

from app.models import Job, JobClass, JobStatus
from app.repositories import job_repo, outbox_repo
from app.services import admission, cost

if TYPE_CHECKING:
    from app.config import Settings
    from app.core.clock import Clock
    from app.core.lua import Scripts
    from app.models import Tenant

log = structlog.get_logger(__name__)

IDEMPOTENCY_INDEX = "uq_jobs_tenant_idempotency_key"


@dataclass(frozen=True)
class SubmitRequest:
    """What a client asks for. The API layer builds this from the request."""

    type: str
    job_class: JobClass
    payload: dict[str, Any]
    idempotency_key: str | None = None
    deadline_at: datetime | None = None
    max_retries: int | None = None  # None: settings.max_retries


@dataclass(frozen=True)
class Submitted:
    job: Job
    replayed: bool


def job_fields(job: Job) -> dict[str, Any]:
    """The fields on every service log line about a job."""
    return {
        "tenant_id": str(job.tenant_id),
        "job_id": str(job.id),
        "class": str(job.job_class),
        "attempt": job.attempt,
    }


async def submit(
    db: AsyncSession,
    scripts: Scripts,
    tenant: Tenant,
    request: SubmitRequest,
    *,
    settings: Settings,
    clock: Clock,
    rng: random.Random,
    trace_parent: str | None = None,
) -> Submitted:
    """Create a job, or return the one this idempotency key already made.

    Raises an AdmissionRejected subclass when admission refuses; nothing is
    written then.
    """
    # Read once: a rollback below expires every object in the session,
    # including the tenant row when it came from this session.
    tenant_id = tenant.id
    key = request.idempotency_key
    if key is not None:
        existing = await job_repo.get_by_idempotency_key(db, tenant_id, key)
        if existing is not None:
            log.info("job.replayed", **job_fields(existing))
            return Submitted(existing, replayed=True)

    units = cost.estimate(request.type, request.payload, settings.max_cost_units)
    await admission.check(scripts, tenant, request.job_class, units, clock, rng)

    job = Job(
        id=uuid.uuid4(),
        tenant_id=tenant_id,
        type=request.type,
        job_class=request.job_class,
        payload=request.payload,
        status=JobStatus.QUEUED,
        attempt=0,
        cost_units=units,
        max_retries=(
            settings.max_retries if request.max_retries is None else request.max_retries
        ),
        idempotency_key=key,
        deadline_at=request.deadline_at,
        trace_parent=trace_parent,
    )
    db.add(job)
    try:
        await db.flush()
        await outbox_repo.add(db, job.id)
        await db.commit()
    except IntegrityError as e:
        await db.rollback()
        if key is None or IDEMPOTENCY_INDEX not in str(e.orig):
            raise
        winner = await job_repo.get_by_idempotency_key(db, tenant_id, key)
        if winner is None:  # the winner rolled back too: let the client retry
            raise
        log.info("job.replayed", race=True, **job_fields(winner))
        return Submitted(winner, replayed=True)

    log.info("job.submitted", cost=units, **job_fields(job))
    return Submitted(job, replayed=False)
