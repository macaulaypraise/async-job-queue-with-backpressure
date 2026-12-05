import uuid
from datetime import datetime
from enum import StrEnum
from typing import Any

from sqlalchemy import DateTime, Integer, String, Text, func
from sqlalchemy.dialects.postgresql import JSON, UUID
from sqlalchemy.orm import Mapped, mapped_column

from app.core.database import Base


class V1JobStatus(StrEnum):
    PENDING = "pending"
    RUNNING = "running"
    COMPLETED = "completed"
    FAILED = "failed"


class V1JobPriority(StrEnum):
    CRITICAL = "critical"
    HIGH = "high"
    NORMAL = "normal"


class V1Job(Base):
    """v1 job row. Kept until Stage 8 removes the v1 routes and workers."""

    __tablename__ = "v1_jobs"

    # Identity
    id: Mapped[uuid.UUID] = mapped_column(
        UUID(as_uuid=True),
        primary_key=True,
        default=uuid.uuid4,
    )

    # What the job does
    payload: Mapped[dict[str, Any]] = mapped_column(JSON, nullable=False)
    result: Mapped[dict[str, Any] | None] = mapped_column(JSON, nullable=True)

    # Routing and scheduling
    priority: Mapped[str] = mapped_column(
        String(20),
        nullable=False,
        default=V1JobPriority.NORMAL,
    )

    # Lifecycle tracking
    status: Mapped[str] = mapped_column(
        String(20),
        nullable=False,
        default=V1JobStatus.PENDING,
    )

    # Retry tracking
    retry_count: Mapped[int] = mapped_column(Integer, default=0, nullable=False)
    max_retries: Mapped[int] = mapped_column(Integer, default=5, nullable=False)
    error: Mapped[str | None] = mapped_column(Text, nullable=True)

    # Worker tracking
    worker_id: Mapped[str | None] = mapped_column(String(100), nullable=True)

    # Heartbeat — updated every 5s by the worker while job is RUNNING
    # If this goes stale, the reaper marks the job FAILED (zombie detection)
    heartbeat_at: Mapped[datetime | None] = mapped_column(
        DateTime(timezone=True),
        nullable=True,
    )

    # Timestamps
    created_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True),
        server_default=func.now(),
        nullable=False,
    )
    updated_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True),
        server_default=func.now(),
        onupdate=func.now(),
        nullable=False,
    )

    def __repr__(self) -> str:
        return f"<V1Job id={self.id} status={self.status} priority={self.priority}>"
