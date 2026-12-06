"""
Application settings.

Every tunable is a typed field with a working local default. Nested values
are set with a double underscore, e.g. SOJOURN_TARGET_MS__HIGH=5000 or
TENANT_DEFAULTS__MAX_INFLIGHT=20. Relationships between settings are checked
when Settings() is built, and every module builds it at import, so a bad
combination stops the API and every worker at startup with one message that
lists every problem.

See .env.example for one line per variable.
"""

from functools import lru_cache
from typing import Literal, Self

from pydantic import BaseModel, Field, PositiveInt, model_validator
from pydantic_settings import BaseSettings, SettingsConfigDict


class ClassQuanta(BaseModel):
    """Class-level DRR quanta: the share of dispatch turns per class.

    Each field has its own default so one value can be overridden alone
    (CLASS_QUANTA__NORMAL=15) without restating the others.
    """

    critical: PositiveInt = 60
    high: PositiveInt = 30
    normal: PositiveInt = 10


class SojournTargets(BaseModel):
    """Per-class queue-wait target in ms; above it the class is overloaded."""

    critical: PositiveInt = 1000
    high: PositiveInt = 5000
    normal: PositiveInt = 30000


class TenantDefaults(BaseModel):
    """Limits a new tenant gets unless its own row says otherwise."""

    weight: PositiveInt = 1  # DRR share relative to other tenants
    rate: float = Field(default=50.0, gt=0)  # token refill, cost units per second
    burst: PositiveInt = 100  # token bucket size, cost units
    backlog_cap: PositiveInt = 5000  # max queued jobs before 429
    max_inflight: PositiveInt = 20  # max jobs in the ready stream at once


class Settings(BaseSettings):
    model_config = SettingsConfigDict(
        env_file=".env",
        env_file_encoding="utf-8",
        case_sensitive=False,
        env_nested_delimiter="__",
        # docker compose reads the same .env for HOST_*_PORT and the dev
        # containers mount it; keys that are not settings must not crash
        # startup.
        extra="ignore",
    )

    # ── App ─────────────────────────────────────────────────────────────────
    app_env: Literal["development", "test", "production"] = "development"
    app_host: str = "0.0.0.0"
    app_port: int = 8000

    # ── Connections ─────────────────────────────────────────────────────────
    redis_url: str = "redis://localhost:6379/0"
    database_url: str = "postgresql+asyncpg://postgres:postgres@localhost:5432/jobqueue"

    # ── v1 (removed with the v1 /jobs routes in Stage 7) ────────────────────
    high_watermark: PositiveInt = 10000
    low_watermark: PositiveInt = 2000
    weight_critical: PositiveInt = 60
    weight_high: PositiveInt = 30
    weight_normal: PositiveInt = 10

    # ── Workers ─────────────────────────────────────────────────────────────
    worker_count: PositiveInt = 4  # concurrent jobs per worker process
    job_timeout_seconds: PositiveInt = 30

    # ── Fair scheduler (hierarchical DRR) ───────────────────────────────────
    class_quanta: ClassQuanta = ClassQuanta()
    tenant_quantum: PositiveInt = 100  # cost units credited per tenant turn x weight
    max_cost_units: PositiveInt = 100  # cap on one job's cost at submit
    ready_bound: PositiveInt = 8  # max entries in the ready stream
    dispatch_batch: PositiveInt = 64  # max dispatches per dispatch.lua call
    dispatch_idle_ms: PositiveInt = 20  # dispatcher sleep after an empty refill

    # ── Overload control (CoDel-style sojourn time) ─────────────────────────
    sojourn_target_ms: SojournTargets = SojournTargets()
    sojourn_interval_ms: PositiveInt = 10000

    # ── Leases, retries, dead letters ───────────────────────────────────────
    lease_ms: PositiveInt = 30000
    max_retries: PositiveInt = 5  # failures retried before DEAD
    max_attempts: PositiveInt = 10  # deliveries before DEAD (crash-loop cap)
    backoff_base_ms: PositiveInt = 1000
    backoff_cap_ms: PositiveInt = 60000

    # ── Tenants ─────────────────────────────────────────────────────────────
    tenant_defaults: TenantDefaults = TenantDefaults()

    # ── Reconciler ──────────────────────────────────────────────────────────
    reconcile_interval_s: PositiveInt = 30
    stuck_after_s: PositiveInt = 900

    # ── Tracing ─────────────────────────────────────────────────────────────
    # Off by default: Jaeger only runs with the obs profile, and an exporter
    # with nowhere to send logs a warning on every batch.
    tracing_enabled: bool = False
    otel_exporter_otlp_endpoint: str = "http://localhost:4318"  # OTLP over HTTP

    @property
    def lease_renew_ms(self) -> int:
        """Workers renew a lease every third of its length."""
        return self.lease_ms // 3

    @model_validator(mode="after")
    def check_relationships(self) -> Self:
        problems: list[str] = []

        # Scheduler
        if self.tenant_quantum < self.max_cost_units:
            problems.append(
                f"TENANT_QUANTUM ({self.tenant_quantum}) must be >= MAX_COST_UNITS "
                f"({self.max_cost_units}); otherwise a tenant needs several turns "
                "to afford its most expensive job"
            )
        if self.ready_bound < self.worker_count:
            problems.append(
                f"READY_BOUND ({self.ready_bound}) must be >= WORKER_COUNT "
                f"({self.worker_count}); set it to about 2 x total worker slots"
            )

        # Overload control
        t = self.sojourn_target_ms
        if not t.critical < t.high < t.normal:
            problems.append(
                "SOJOURN_TARGET_MS must rise by class (critical < high < normal), "
                f"got {t.critical} / {t.high} / {t.normal}"
            )

        # Leases and retries
        if self.lease_renew_ms < 1000:
            problems.append(
                f"LEASE_MS ({self.lease_ms}) must be >= 3000 so the renew period "
                "(LEASE_MS / 3) is at least one second"
            )
        if self.max_attempts <= self.max_retries:
            problems.append(
                f"MAX_ATTEMPTS ({self.max_attempts}) must be > MAX_RETRIES "
                f"({self.max_retries}); a job needs MAX_RETRIES + 1 attempts to "
                "use its retries"
            )
        if self.backoff_base_ms > self.backoff_cap_ms:
            problems.append(
                f"BACKOFF_BASE_MS ({self.backoff_base_ms}) must be <= "
                f"BACKOFF_CAP_MS ({self.backoff_cap_ms})"
            )

        # Tenants
        if self.tenant_defaults.burst < self.max_cost_units:
            problems.append(
                f"TENANT_DEFAULTS__BURST ({self.tenant_defaults.burst}) must be >= "
                f"MAX_COST_UNITS ({self.max_cost_units}); a bucket smaller than "
                "one job's cost can never admit that job"
            )

        # Reconciler
        if self.stuck_after_s * 1000 <= self.lease_ms:
            problems.append(
                f"STUCK_AFTER_S ({self.stuck_after_s}) must exceed LEASE_MS "
                f"({self.lease_ms} ms); a job holding a live lease is not stuck"
            )

        # v1
        if self.high_watermark <= self.low_watermark:
            problems.append(
                f"HIGH_WATERMARK ({self.high_watermark}) must be > LOW_WATERMARK "
                f"({self.low_watermark})"
            )
        weights = self.weight_critical + self.weight_high + self.weight_normal
        if weights != 100:
            problems.append(
                "WEIGHT_CRITICAL + WEIGHT_HIGH + WEIGHT_NORMAL must be 100, "
                f"got {weights}"
            )

        if problems:
            raise ValueError("invalid configuration:\n  - " + "\n  - ".join(problems))
        return self


@lru_cache
def get_settings() -> Settings:
    return Settings()
