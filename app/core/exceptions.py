class BackpressureError(Exception):
    """Queue depth exceeded the high watermark."""

    pass


class JobNotFoundError(Exception):
    """No job exists with the given ID."""

    def __init__(self, job_id: str):
        self.job_id = job_id
        super().__init__(f"Job {job_id} not found")


class InvalidPriorityError(Exception):
    """Client supplied an unknown priority value."""

    def __init__(self, value: str):
        self.value = value
        super().__init__(f"Invalid priority: {value!r}. Use critical, high, or normal")


# ── v2 admission ─────────────────────────────────────────────────────────────


class AdmissionRejected(Exception):
    """A submit refused before anything was written. Nothing was charged.

    `retry_after_ms` is when a retry may succeed; the API rounds it up to
    whole seconds for the Retry-After header. 0 means a retry cannot help.
    """

    reason = "rejected"
    http_status = 429

    def __init__(self, retry_after_ms: int) -> None:
        self.retry_after_ms = retry_after_ms
        super().__init__(f"{self.reason}: retry after {retry_after_ms} ms")


class QuotaExceeded(AdmissionRejected):
    """The tenant's token bucket is short: the tenant is over its own rate."""

    reason = "quota"


class BacklogFull(AdmissionRejected):
    """The tenant already has its maximum number of jobs waiting."""

    reason = "backlog"


class CostExceedsBurst(AdmissionRejected):
    """One job costs more than the tenant's whole bucket: never admissible."""

    reason = "too_large"
    http_status = 422


class Overloaded(AdmissionRejected):
    """The system is shedding this class: we are over our limit, not the tenant."""

    reason = "overloaded"
    http_status = 503
