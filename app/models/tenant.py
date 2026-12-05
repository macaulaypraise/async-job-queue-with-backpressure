import uuid
from datetime import datetime

from sqlalchemy import CheckConstraint, DateTime, Float, Integer, String, func
from sqlalchemy.dialects.postgresql import UUID
from sqlalchemy.orm import Mapped, mapped_column

from app.core.database import Base


class Tenant(Base):
    """A client of the queue. Weight and quotas drive admission and DRR.

    Only the SHA-256 of the API key is stored; keys are random and long, so a
    fast hash is enough (no password-style stretching needed).
    """

    __tablename__ = "tenants"
    __table_args__ = (
        CheckConstraint("weight > 0", name="ck_tenants_weight_positive"),
        CheckConstraint("rate > 0", name="ck_tenants_rate_positive"),
        CheckConstraint("burst > 0", name="ck_tenants_burst_positive"),
        CheckConstraint("backlog_cap > 0", name="ck_tenants_backlog_cap_positive"),
        CheckConstraint("max_inflight > 0", name="ck_tenants_max_inflight_positive"),
    )

    id: Mapped[uuid.UUID] = mapped_column(
        UUID(as_uuid=True), primary_key=True, default=uuid.uuid4
    )
    name: Mapped[str] = mapped_column(String(100), unique=True, nullable=False)
    api_key_hash: Mapped[str] = mapped_column(String(64), unique=True, nullable=False)
    tier: Mapped[str] = mapped_column(String(20), nullable=False)

    # Scheduling share and quotas (defaults come from settings.tenant_defaults)
    weight: Mapped[int] = mapped_column(Integer, nullable=False)
    rate: Mapped[float] = mapped_column(Float, nullable=False)  # cost units / s
    burst: Mapped[int] = mapped_column(Integer, nullable=False)  # cost units
    backlog_cap: Mapped[int] = mapped_column(Integer, nullable=False)
    max_inflight: Mapped[int] = mapped_column(Integer, nullable=False)

    created_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), server_default=func.now(), nullable=False
    )

    def __repr__(self) -> str:
        return f"<Tenant name={self.name} tier={self.tier} weight={self.weight}>"
