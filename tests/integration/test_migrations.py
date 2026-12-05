"""Stage 4 gate, automated: the migration chain round-trips and matches the models.

Runs alembic against a throwaway database next to the test database, so the
test database itself (built from the models) is never touched.
"""

import os
import subprocess
import sys
import uuid
from collections.abc import AsyncGenerator
from pathlib import Path

import asyncpg
import pytest
from sqlalchemy.engine import make_url

from app.config import get_settings

REPO_ROOT = Path(__file__).resolve().parents[2]
V1_REVISION = "f208c2ed7232"


def _asyncpg_dsn(url) -> str:
    return url.set(drivername="postgresql").render_as_string(hide_password=False)


@pytest.fixture
async def scratch_db() -> AsyncGenerator[str]:
    """A fresh empty database; yields its SQLAlchemy URL, drops it afterwards."""
    base = make_url(get_settings().database_url)
    name = f"{base.database}_mig_{uuid.uuid4().hex[:8]}"
    admin = await asyncpg.connect(_asyncpg_dsn(base))
    try:
        await admin.execute(f'CREATE DATABASE "{name}"')
        yield base.set(database=name).render_as_string(hide_password=False)
    finally:
        await admin.execute(f'DROP DATABASE IF EXISTS "{name}" WITH (FORCE)')
        await admin.close()


def alembic(db_url: str, *args: str) -> subprocess.CompletedProcess[str]:
    env = {**os.environ, "DATABASE_URL": db_url, "APP_ENV": "test"}
    result = subprocess.run(
        [sys.executable, "-m", "alembic", *args],
        cwd=REPO_ROOT,
        env=env,
        capture_output=True,
        text=True,
        timeout=120,
    )
    assert result.returncode == 0, f"alembic {' '.join(args)}:\n{result.stderr}"
    return result


async def query(db_url: str, sql: str):
    conn = await asyncpg.connect(_asyncpg_dsn(make_url(db_url)))
    try:
        return await conn.fetch(sql)
    finally:
        await conn.close()


async def test_upgrade_downgrade_upgrade_keeps_v1_rows(scratch_db: str):
    # A database at v1 with one v1 job in it.
    alembic(scratch_db, "upgrade", V1_REVISION)
    await query(
        scratch_db,
        "INSERT INTO jobs (id, payload, priority, status, retry_count, max_retries) "
        "VALUES (gen_random_uuid(), '{}', 'high', 'completed', 0, 5)",
    )

    alembic(scratch_db, "upgrade", "head")
    assert (await query(scratch_db, "SELECT count(*) FROM v1_jobs"))[0][0] == 1

    alembic(scratch_db, "downgrade", "-1")
    assert (await query(scratch_db, "SELECT count(*) FROM jobs"))[0][0] == 1
    leftover = await query(
        scratch_db,
        "SELECT typname FROM pg_type WHERE typname IN ('job_status', 'job_class')",
    )
    assert leftover == [], "downgrade must drop the enum types"

    alembic(scratch_db, "upgrade", "head")
    assert (await query(scratch_db, "SELECT count(*) FROM v1_jobs"))[0][0] == 1


async def test_models_match_migrations(scratch_db: str):
    alembic(scratch_db, "upgrade", "head")
    alembic(scratch_db, "check")  # exits non-zero if autogenerate finds a diff


async def test_head_has_the_v2_indexes(scratch_db: str):
    alembic(scratch_db, "upgrade", "head")
    rows = await query(
        scratch_db,
        "SELECT indexname, indexdef FROM pg_indexes "
        "WHERE tablename IN ('jobs', 'outbox', 'job_failures')",
    )
    indexes = {r["indexname"]: r["indexdef"] for r in rows}

    assert "UNIQUE" in indexes["uq_jobs_tenant_idempotency_key"]
    assert (
        "WHERE (idempotency_key IS NOT NULL)"
        in indexes["uq_jobs_tenant_idempotency_key"]
    )
    assert "QUEUED" in indexes["ix_jobs_reconcile"]
    assert "RUNNING" in indexes["ix_jobs_reconcile"]
    assert "WHERE (relayed_at IS NULL)" in indexes["ix_outbox_unrelayed"]
    assert "ix_job_failures_job_id_attempt" in indexes
