import uuid
from datetime import datetime
from enum import StrEnum
from typing import Any

from sqlalchemy import (
    CheckConstraint,
    DateTime,
    Enum,
    ForeignKey,
    Index,
    Integer,
    String,
    Text,
    func,
    text,
)
from sqlalchemy.dialects.postgresql import JSONB, UUID
from sqlalchemy.orm import Mapped, mapped_column

from app.core.database import Base


class JobStatus(StrEnum):
    """States of DESIGN.md 4.1. SUCCEEDED, DEAD, EXPIRED, CANCELLED are terminal."""

    QUEUED = "QUEUED"
    RUNNING = "RUNNING"
    SUCCEEDED = "SUCCEEDED"
    DEAD = "DEAD"
    EXPIRED = "EXPIRED"
    CANCELLED = "CANCELLED"


TERMINAL_STATUSES = frozenset(
    {JobStatus.SUCCEEDED, JobStatus.DEAD, JobStatus.EXPIRED, JobStatus.CANCELLED}
)


class JobClass(StrEnum):
    """Service class. Order of shedding under overload: normal, then high."""

    CRITICAL = "critical"
    HIGH = "high"
    NORMAL = "normal"


def _pg_enum(enum_cls: type[StrEnum], name: str) -> Enum:
    # Store the enum values (not the Python member names) in a native type.
    return Enum(
        enum_cls,
        name=name,
        values_callable=lambda members: [m.value for m in members],
    )


class Job(Base):
    __tablename__ = "jobs"
    __table_args__ = (
        # Idempotent submit: one key per tenant; jobs without a key never clash.
        Index(
            "uq_jobs_tenant_idempotency_key",
            "tenant_id",
            "idempotency_key",
            unique=True,
            postgresql_where=text("idempotency_key IS NOT NULL"),
        ),
        # Reconciler: non-terminal jobs not updated for STUCK_AFTER_S.
        Index(
            "ix_jobs_reconcile",
            "updated_at",
            postgresql_where=text("status IN ('QUEUED', 'RUNNING')"),
        ),
        CheckConstraint("cost_units >= 1", name="ck_jobs_cost_units_positive"),
        CheckConstraint(
            "cost_actual IS NULL OR cost_actual >= 0",
            name="ck_jobs_cost_actual_non_negative",
        ),
        CheckConstraint("attempt >= 0", name="ck_jobs_attempt_non_negative"),
        CheckConstraint("retry_count >= 0", name="ck_jobs_retry_count_non_negative"),
        CheckConstraint("max_retries >= 0", name="ck_jobs_max_retries_non_negative"),
    )

    id: Mapped[uuid.UUID] = mapped_column(
        UUID(as_uuid=True), primary_key=True, default=uuid.uuid4
    )
    tenant_id: Mapped[uuid.UUID] = mapped_column(
        UUID(as_uuid=True),
        ForeignKey("tenants.id", ondelete="RESTRICT"),
        nullable=False,
    )

    # What to run
    type: Mapped[str] = mapped_column(String(50), nullable=False)
    job_class: Mapped[JobClass] = mapped_column(
        _pg_enum(JobClass, "job_class"), nullable=False
    )
    payload: Mapped[dict[str, Any]] = mapped_column(JSONB, nullable=False)
    result: Mapped[dict[str, Any] | None] = mapped_column(JSONB, nullable=True)

    # State. attempt is the fencing token: every claim increments it, and
    # complete / requeue / dead only match the current attempt.
    status: Mapped[JobStatus] = mapped_column(
        _pg_enum(JobStatus, "job_status"),
        nullable=False,
        default=JobStatus.QUEUED,
        server_default=JobStatus.QUEUED.value,
    )
    attempt: Mapped[int] = mapped_column(
        Integer, nullable=False, default=0, server_default="0"
    )
    retry_count: Mapped[int] = mapped_column(
        Integer, nullable=False, default=0, server_default="0"
    )
    max_retries: Mapped[int] = mapped_column(Integer, nullable=False)
    last_error: Mapped[str | None] = mapped_column(Text, nullable=True)

    # Cost in scheduler units: estimated at submit, corrected at completion.
    cost_units: Mapped[int] = mapped_column(
        Integer, nullable=False, default=1, server_default="1"
    )
    cost_actual: Mapped[int | None] = mapped_column(Integer, nullable=True)

    idempotency_key: Mapped[str | None] = mapped_column(String(255), nullable=True)
    deadline_at: Mapped[datetime | None] = mapped_column(
        DateTime(timezone=True), nullable=True
    )
    trace_parent: Mapped[str | None] = mapped_column(String(64), nullable=True)

    created_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), server_default=func.now(), nullable=False
    )
    started_at: Mapped[datetime | None] = mapped_column(
        DateTime(timezone=True), nullable=True
    )
    finished_at: Mapped[datetime | None] = mapped_column(
        DateTime(timezone=True), nullable=True
    )
    # Set on every ORM or Core update(); the reconciler's stuck-job index
    # depends on it. Hand-written SQL must set it too.
    updated_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True),
        server_default=func.now(),
        onupdate=func.now(),
        nullable=False,
    )

    def __repr__(self) -> str:
        return (
            f"<Job id={self.id} class={self.job_class} status={self.status} "
            f"attempt={self.attempt}>"
        )
