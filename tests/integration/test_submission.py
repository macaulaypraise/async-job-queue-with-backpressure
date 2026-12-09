"""services.submission: one transaction, replays that charge nothing, the race."""

import asyncio
import random

import pytest
from sqlalchemy import func, select
from sqlalchemy.exc import IntegrityError
from sqlalchemy.ext.asyncio import AsyncEngine, async_sessionmaker
from structlog.testing import capture_logs

from app.config import get_settings
from app.core.clock import FakeClock
from app.core.exceptions import Overloaded, QuotaExceeded
from app.core.lua import Scripts
from app.models import Job, JobClass, JobStatus, Outbox, Tenant
from app.repositories import job_repo
from app.services import submission
from app.services.submission import SubmitRequest
from tests.integration.factories import add, make_tenant

SETTINGS = get_settings()


@pytest.fixture
async def tenant(db) -> Tenant:
    t = make_tenant()
    t.rate, t.burst = 1.0, 10
    await add(db, t)
    return t


@pytest.fixture
def scripts(redis) -> Scripts:
    return Scripts(redis)


@pytest.fixture
def clock() -> FakeClock:
    return FakeClock()


async def run(db, scripts, tenant, clock, **req) -> submission.Submitted:
    base = {"type": "noop", "job_class": JobClass.NORMAL, "payload": {}}
    base.update(req)
    return await submission.submit(
        db,
        scripts,
        tenant,
        SubmitRequest(**base),
        settings=SETTINGS,
        clock=clock,
        rng=random.Random(0),
        trace_parent="00-" + "a" * 32 + "-" + "b" * 16 + "-01",
    )


async def counts(db) -> tuple[int, int]:
    jobs = (await db.execute(select(func.count()).select_from(Job))).scalar_one()
    rows = (await db.execute(select(func.count()).select_from(Outbox))).scalar_one()
    return jobs, rows


async def tokens(redis, scripts, tenant) -> float:
    return float(await redis.hget(scripts.keys.bucket(str(tenant.id)), "tokens"))


async def test_submit_writes_the_job_and_its_outbox_row(
    db, redis, scripts, tenant, clock
):
    with capture_logs() as logs:
        out = await run(
            db,
            scripts,
            tenant,
            clock,
            type="llm_call",
            payload={"tokens": 2_500},
            job_class=JobClass.HIGH,
        )
    assert not out.replayed
    job = await job_repo.get(db, out.job.id)
    assert (job.status, job.cost_units, job.attempt) == (JobStatus.QUEUED, 3, 0)
    assert job.trace_parent.startswith("00-aaaa")
    assert job.max_retries == SETTINGS.max_retries
    assert await counts(db) == (1, 1)
    assert await tokens(redis, scripts, tenant) == 7  # charged the estimate
    [line] = [x for x in logs if x["event"] == "job.submitted"]
    assert {k: line[k] for k in ("tenant_id", "job_id", "class", "attempt")} == {
        "tenant_id": str(tenant.id),
        "job_id": str(job.id),
        "class": "high",
        "attempt": 0,
    }


async def test_a_replay_returns_the_same_job_and_charges_nothing(
    db, redis, scripts, tenant, clock
):
    first = await run(db, scripts, tenant, clock, idempotency_key="k1")
    before = await tokens(redis, scripts, tenant)
    again = await run(db, scripts, tenant, clock, idempotency_key="k1")
    assert (again.replayed, again.job.id) == (True, first.job.id)
    assert await counts(db) == (1, 1)
    assert await tokens(redis, scripts, tenant) == before


async def test_a_replay_is_answered_even_while_over_quota(db, scripts, tenant, clock):
    first = await run(db, scripts, tenant, clock, idempotency_key="k1")
    await run(db, scripts, tenant, clock, type="llm_call", payload={"tokens": 9_000})
    with pytest.raises(QuotaExceeded):  # the bucket is empty now
        await run(db, scripts, tenant, clock)
    again = await run(db, scripts, tenant, clock, idempotency_key="k1")
    assert again.job.id == first.job.id


async def test_keys_are_per_tenant(db, scripts, tenant, clock):
    other = make_tenant("other")
    await add(db, other)
    a = await run(db, scripts, tenant, clock, idempotency_key="same")
    b = await run(db, scripts, other, clock, idempotency_key="same")
    assert a.job.id != b.job.id and not b.replayed


async def test_without_a_key_every_submit_is_a_new_job(db, scripts, tenant, clock):
    a = await run(db, scripts, tenant, clock)
    b = await run(db, scripts, tenant, clock)
    assert a.job.id != b.job.id
    assert await counts(db) == (2, 2)


async def test_a_rejected_submit_writes_nothing(db, redis, scripts, tenant, clock):
    await redis.set(scripts.keys.shed("normal"), 5_000)
    with pytest.raises(Overloaded):
        await run(db, scripts, tenant, clock, idempotency_key="k1")
    assert await counts(db) == (0, 0)
    await redis.delete(scripts.keys.shed("normal"))
    out = await run(db, scripts, tenant, clock, idempotency_key="k1")
    assert not out.replayed  # the key was never used


async def test_losing_the_insert_race_returns_the_winner(
    db, engine: AsyncEngine, scripts, tenant, clock, monkeypatch
):
    """Forced: the lookup misses, then the insert hits the unique index.

    The tenant row comes from the same session as the submit, as it will
    behind the API's auth dependency, so the rollback expires it.
    """
    winner = Job(
        tenant_id=tenant.id,
        type="noop",
        job_class=JobClass.NORMAL,
        payload={},
        max_retries=1,
        idempotency_key="k1",
    )
    await add(db, winner)
    winner_id = winner.id  # the rollback inside submit expires `winner`
    real = job_repo.get_by_idempotency_key
    calls = []

    async def miss_first(*args):
        calls.append(args)
        return None if len(calls) == 1 else await real(*args)

    monkeypatch.setattr(job_repo, "get_by_idempotency_key", miss_first)
    with capture_logs() as logs:
        out = await run(db, scripts, tenant, clock, idempotency_key="k1")
    assert (out.replayed, out.job.id) == (True, winner_id)
    assert await counts(db) == (1, 0)  # no second job, no stray outbox row
    assert any(x.get("race") for x in logs if x["event"] == "job.replayed")


async def test_concurrent_submits_with_one_key_make_one_job(
    engine: AsyncEngine, db, scripts, tenant, clock
):
    sessions = async_sessionmaker(engine, expire_on_commit=False)

    async def one():
        async with sessions() as s:
            return await run(s, scripts, tenant, clock, idempotency_key="k1")

    results = await asyncio.gather(*(one() for _ in range(5)))
    assert len({r.job.id for r in results}) == 1
    assert sum(not r.replayed for r in results) == 1
    assert await counts(db) == (1, 1)


async def test_other_integrity_errors_are_not_mistaken_for_a_replay(db, scripts, clock):
    ghost = make_tenant("ghost")  # never inserted: the foreign key fails
    with pytest.raises(IntegrityError):
        await run(db, scripts, ghost, clock, idempotency_key="k1")
