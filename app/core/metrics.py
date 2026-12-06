"""
Prometheus metrics for the Async Job Queue.

All metrics are defined here once and imported where needed.
This avoids duplicate registration errors from multiple imports.

v2 metrics (companion guide, Observability) are declared first. The v1
metrics below them go with the v1 routes and reaper in Stages 7 and 8.
"""

from prometheus_client import Counter, Gauge, Histogram

# ── v2 ───────────────────────────────────────────────────────────────────────
# Label values. A tenant label is fine with a handful of demo tenants; a real
# deployment would label by tier or top-N tenants instead.
CLASSES = ("critical", "high", "normal")
REJECTION_REASONS = ("quota", "backlog", "too_large", "overloaded")
FENCED_OPERATIONS = ("claim", "complete", "requeue", "dead")
FINISHED_STATUSES = ("SUCCEEDED", "DEAD", "EXPIRED", "CANCELLED")
RECONCILER_ACTIONS = ("expired", "rerelayed")

# Boundaries at the critical SLO (1 s) and the class targets (1, 5, 30 s).
SOJOURN_BUCKETS = (0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1, 2.5, 5, 10, 30, 60, 120, 300)

job_sojourn_seconds = Histogram(
    "job_sojourn_seconds",
    "Time from enqueue to dispatch into the ready stream",
    labelnames=["class"],
    buckets=SOJOURN_BUCKETS,
)
served_cost_units_total = Counter(
    "served_cost_units_total",
    "Cost units dispatched; fairness is measured on this, not on job counts",
    labelnames=["tenant", "class"],
)
admission_rejections_total = Counter(
    "admission_rejections_total",
    "Submits rejected: quota/backlog/too_large are 429, overloaded is 503",
    labelnames=["reason", "class"],
)
shed_active = Gauge(
    "shed_active",
    "1 while the class is being shed by the sojourn controller",
    labelnames=["class"],
)
backlog_jobs = Gauge(
    "backlog_jobs",
    "Jobs waiting in tenant backlogs; alert and scale on this, not on ready",
    labelnames=["class"],
)
ready_stream_length = Gauge(
    "ready_stream_length",
    "Entries in the ready stream (bounded by design)",
)
tenant_inflight = Gauge(
    "tenant_inflight",
    "Jobs a tenant has in the ready stream",
    labelnames=["tenant"],
)
lease_reclaims_total = Counter(
    "lease_reclaims_total",
    "Entries a worker reclaimed after another worker's lease expired",
)
fenced_rejections_total = Counter(
    "fenced_rejections_total",
    "Guarded updates that matched no row (stale attempt or terminal job)",
    labelnames=["operation"],
)
jobs_finished_total = Counter(
    "jobs_finished_total",
    "Jobs reaching a terminal state; the DEAD rate is the DLQ rate",
    labelnames=["status", "class"],
)
outbox_lag_seconds = Gauge(
    "outbox_lag_seconds",
    "Age of the oldest unrelayed outbox row",
)
reconciler_actions_total = Counter(
    "reconciler_actions_total",
    "Jobs the reconciler expired or re-relayed",
    labelnames=["action"],
)

# Create the fixed-label series at zero so dashboards and rate() see them
# before the first event. Tenant-labelled series appear on first use.
for _cls in CLASSES:
    job_sojourn_seconds.labels(_cls)
    shed_active.labels(_cls).set(0)
    backlog_jobs.labels(_cls).set(0)
    for _reason in REJECTION_REASONS:
        admission_rejections_total.labels(_reason, _cls)
    for _status in FINISHED_STATUSES:
        jobs_finished_total.labels(_status, _cls)
for _op in FENCED_OPERATIONS:
    fenced_rejections_total.labels(_op)
for _action in RECONCILER_ACTIONS:
    reconciler_actions_total.labels(_action)

# ── v1 (removed with the v1 routes and reaper) ───────────────────────────────

queue_depth = Gauge(
    "queue_depth",
    "Current number of messages in each priority stream",
    labelnames=["priority"],
)

jobs_processed_total = Counter(
    "jobs_processed_total",
    "Total jobs processed by workers",
    labelnames=["status"],  # completed | failed
)

backpressure_rejections_total = Counter(
    "backpressure_rejections_total",
    "Total number of job submissions rejected due to backpressure (503)",
)

zombie_jobs_reaped_total = Counter(
    "zombie_jobs_reaped_total",
    "Total zombie jobs detected via stale heartbeat and marked FAILED",
)


# Force registration so they appear with 0.0 values even if not yet triggered
queue_depth.labels(priority="critical").set(0)
queue_depth.labels(priority="high").set(0)
queue_depth.labels(priority="normal").set(0)

jobs_processed_total.labels(status="completed").inc(0)
jobs_processed_total.labels(status="failed").inc(0)

backpressure_rejections_total.inc(0)
zombie_jobs_reaped_total.inc(0)
