import uuid
from datetime import datetime

from sqlalchemy import BigInteger, DateTime, ForeignKey, Identity, Index, func, text
from sqlalchemy.dialects.postgresql import UUID
from sqlalchemy.orm import Mapped, mapped_column

from app.core.database import Base


class Outbox(Base):
    """A job waiting to be pushed to Redis. Written in the submit transaction.

    The relay reads unrelayed rows in id order (FOR UPDATE SKIP LOCKED),
    pushes them with relay_push.lua and sets relayed_at. The reconciler and
    DLQ replay add a new row for a job Redis has lost.
    """

    __tablename__ = "outbox"
    __table_args__ = (
        Index(
            "ix_outbox_unrelayed",
            "id",
            postgresql_where=text("relayed_at IS NULL"),
        ),
    )

    id: Mapped[int] = mapped_column(BigInteger, Identity(), primary_key=True)
    job_id: Mapped[uuid.UUID] = mapped_column(
        UUID(as_uuid=True),
        ForeignKey("jobs.id", ondelete="CASCADE"),
        nullable=False,
    )
    created_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), server_default=func.now(), nullable=False
    )
    relayed_at: Mapped[datetime | None] = mapped_column(
        DateTime(timezone=True), nullable=True
    )
