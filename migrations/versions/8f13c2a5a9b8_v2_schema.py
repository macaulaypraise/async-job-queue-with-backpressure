"""v2 schema: tenants, jobs, outbox, job_failures, side_effects

The v1 jobs table is renamed to v1_jobs, with its rows, so the v1 routes and
workers keep running until Stage 8 removes them. The v2 tables take their
final names now.

Revision ID: 8f13c2a5a9b8
Revises: f208c2ed7232
Create Date: 2026-12-05

"""

from collections.abc import Sequence

import sqlalchemy as sa
from alembic import op
from sqlalchemy.dialects import postgresql

revision: str = "8f13c2a5a9b8"
down_revision: str | Sequence[str] | None = "f208c2ed7232"
branch_labels: str | Sequence[str] | None = None
depends_on: str | Sequence[str] | None = None

JOB_STATUS = ("QUEUED", "RUNNING", "SUCCEEDED", "DEAD", "EXPIRED", "CANCELLED")
JOB_CLASS = ("critical", "high", "normal")


def upgrade() -> None:
    # ── v1: move aside. Its primary key index must move too, or it would
    # collide with the new jobs table's jobs_pkey.
    op.rename_table("jobs", "v1_jobs")
    op.execute("ALTER INDEX jobs_pkey RENAME TO v1_jobs_pkey")

    # ── enums (created explicitly so downgrade can drop them explicitly)
    job_status = postgresql.ENUM(*JOB_STATUS, name="job_status", create_type=False)
    job_class = postgresql.ENUM(*JOB_CLASS, name="job_class", create_type=False)
    job_status.create(op.get_bind())
    job_class.create(op.get_bind())

    # ── tenants
    op.create_table(
        "tenants",
        sa.Column("id", sa.UUID(), nullable=False),
        sa.Column("name", sa.String(length=100), nullable=False),
        sa.Column("api_key_hash", sa.String(length=64), nullable=False),
        sa.Column("tier", sa.String(length=20), nullable=False),
        sa.Column("weight", sa.Integer(), nullable=False),
        sa.Column("rate", sa.Float(), nullable=False),
        sa.Column("burst", sa.Integer(), nullable=False),
        sa.Column("backlog_cap", sa.Integer(), nullable=False),
        sa.Column("max_inflight", sa.Integer(), nullable=False),
        sa.Column(
            "created_at",
            sa.DateTime(timezone=True),
            server_default=sa.text("now()"),
            nullable=False,
        ),
        sa.CheckConstraint("weight > 0", name="ck_tenants_weight_positive"),
        sa.CheckConstraint("rate > 0", name="ck_tenants_rate_positive"),
        sa.CheckConstraint("burst > 0", name="ck_tenants_burst_positive"),
        sa.CheckConstraint("backlog_cap > 0", name="ck_tenants_backlog_cap_positive"),
        sa.CheckConstraint("max_inflight > 0", name="ck_tenants_max_inflight_positive"),
        sa.PrimaryKeyConstraint("id"),
        sa.UniqueConstraint("api_key_hash"),
        sa.UniqueConstraint("name"),
    )

    # ── jobs
    op.create_table(
        "jobs",
        sa.Column("id", sa.UUID(), nullable=False),
        sa.Column("tenant_id", sa.UUID(), nullable=False),
        sa.Column("type", sa.String(length=50), nullable=False),
        sa.Column("job_class", job_class, nullable=False),
        sa.Column("payload", postgresql.JSONB(astext_type=sa.Text()), nullable=False),
        sa.Column("result", postgresql.JSONB(astext_type=sa.Text()), nullable=True),
        sa.Column("status", job_status, server_default="QUEUED", nullable=False),
        sa.Column("attempt", sa.Integer(), server_default="0", nullable=False),
        sa.Column("retry_count", sa.Integer(), server_default="0", nullable=False),
        sa.Column("max_retries", sa.Integer(), nullable=False),
        sa.Column("last_error", sa.Text(), nullable=True),
        sa.Column("cost_units", sa.Integer(), server_default="1", nullable=False),
        sa.Column("cost_actual", sa.Integer(), nullable=True),
        sa.Column("idempotency_key", sa.String(length=255), nullable=True),
        sa.Column("deadline_at", sa.DateTime(timezone=True), nullable=True),
        sa.Column("trace_parent", sa.String(length=64), nullable=True),
        sa.Column(
            "created_at",
            sa.DateTime(timezone=True),
            server_default=sa.text("now()"),
            nullable=False,
        ),
        sa.Column("started_at", sa.DateTime(timezone=True), nullable=True),
        sa.Column("finished_at", sa.DateTime(timezone=True), nullable=True),
        sa.Column(
            "updated_at",
            sa.DateTime(timezone=True),
            server_default=sa.text("now()"),
            nullable=False,
        ),
        sa.CheckConstraint("cost_units >= 1", name="ck_jobs_cost_units_positive"),
        sa.CheckConstraint(
            "cost_actual IS NULL OR cost_actual >= 0",
            name="ck_jobs_cost_actual_non_negative",
        ),
        sa.CheckConstraint("attempt >= 0", name="ck_jobs_attempt_non_negative"),
        sa.CheckConstraint("retry_count >= 0", name="ck_jobs_retry_count_non_negative"),
        sa.CheckConstraint("max_retries >= 0", name="ck_jobs_max_retries_non_negative"),
        sa.ForeignKeyConstraint(["tenant_id"], ["tenants.id"], ondelete="RESTRICT"),
        sa.PrimaryKeyConstraint("id"),
    )
    op.create_index(
        "uq_jobs_tenant_idempotency_key",
        "jobs",
        ["tenant_id", "idempotency_key"],
        unique=True,
        postgresql_where=sa.text("idempotency_key IS NOT NULL"),
    )
    op.create_index(
        "ix_jobs_reconcile",
        "jobs",
        ["updated_at"],
        postgresql_where=sa.text("status IN ('QUEUED', 'RUNNING')"),
    )

    # ── outbox
    op.create_table(
        "outbox",
        sa.Column("id", sa.BigInteger(), sa.Identity(), nullable=False),
        sa.Column("job_id", sa.UUID(), nullable=False),
        sa.Column(
            "created_at",
            sa.DateTime(timezone=True),
            server_default=sa.text("now()"),
            nullable=False,
        ),
        sa.Column("relayed_at", sa.DateTime(timezone=True), nullable=True),
        sa.ForeignKeyConstraint(["job_id"], ["jobs.id"], ondelete="CASCADE"),
        sa.PrimaryKeyConstraint("id"),
    )
    op.create_index(
        "ix_outbox_unrelayed",
        "outbox",
        ["id"],
        postgresql_where=sa.text("relayed_at IS NULL"),
    )

    # ── job_failures
    op.create_table(
        "job_failures",
        sa.Column("id", sa.BigInteger(), sa.Identity(), nullable=False),
        sa.Column("job_id", sa.UUID(), nullable=False),
        sa.Column("attempt", sa.Integer(), nullable=False),
        sa.Column("worker_id", sa.String(length=100), nullable=False),
        sa.Column("error", sa.Text(), nullable=False),
        sa.Column(
            "created_at",
            sa.DateTime(timezone=True),
            server_default=sa.text("now()"),
            nullable=False,
        ),
        sa.ForeignKeyConstraint(["job_id"], ["jobs.id"], ondelete="CASCADE"),
        sa.PrimaryKeyConstraint("id"),
    )
    op.create_index(
        "ix_job_failures_job_id_attempt", "job_failures", ["job_id", "attempt"]
    )

    # ── side_effects
    op.create_table(
        "side_effects",
        sa.Column("job_id", sa.UUID(), nullable=False),
        sa.Column("kind", sa.String(length=50), nullable=False),
        sa.Column(
            "created_at",
            sa.DateTime(timezone=True),
            server_default=sa.text("now()"),
            nullable=False,
        ),
        sa.ForeignKeyConstraint(["job_id"], ["jobs.id"], ondelete="CASCADE"),
        sa.PrimaryKeyConstraint("job_id"),
    )


def downgrade() -> None:
    op.drop_table("side_effects")
    op.drop_index("ix_job_failures_job_id_attempt", table_name="job_failures")
    op.drop_table("job_failures")
    op.drop_index("ix_outbox_unrelayed", table_name="outbox")
    op.drop_table("outbox")
    op.drop_index("ix_jobs_reconcile", table_name="jobs")
    op.drop_index("uq_jobs_tenant_idempotency_key", table_name="jobs")
    op.drop_table("jobs")
    op.drop_table("tenants")

    # drop_table leaves enum types behind; a second upgrade would then fail
    # on CREATE TYPE.
    postgresql.ENUM(name="job_class").drop(op.get_bind())
    postgresql.ENUM(name="job_status").drop(op.get_bind())

    op.execute("ALTER INDEX v1_jobs_pkey RENAME TO jobs_pkey")
    op.rename_table("v1_jobs", "jobs")
