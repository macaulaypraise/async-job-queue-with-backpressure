"""The v2 metrics exist with the agreed names, types and labels."""

import pytest
from prometheus_client import REGISTRY

from app.core import metrics

# name -> (type, labels), from the companion guide's Observability table
V2 = {
    "job_sojourn_seconds": ("histogram", ("class",)),
    "served_cost_units": ("counter", ("tenant", "class")),
    "admission_rejections": ("counter", ("reason", "class")),
    "shed_active": ("gauge", ("class",)),
    "backlog_jobs": ("gauge", ("class",)),
    "ready_stream_length": ("gauge", ()),
    "tenant_inflight": ("gauge", ("tenant",)),
    "lease_reclaims": ("counter", ()),
    "fenced_rejections": ("counter", ("operation",)),
    "jobs_finished": ("counter", ("status", "class")),
    "outbox_lag_seconds": ("gauge", ()),
    "reconciler_actions": ("counter", ("action",)),
}


def families() -> dict:
    return {m.name: m for m in REGISTRY.collect()}


@pytest.mark.parametrize(("name", "spec"), V2.items())
def test_metric_is_registered(name, spec):
    kind, labels = spec
    family = families()[name]
    assert family.type == kind
    for sample in family.samples:
        sample_labels = set(sample.labels) - {"le"}
        assert sample_labels <= set(labels)


def test_class_series_exist_before_the_first_event():
    """Pre-created at import, so dashboards and rate() see every class.

    Checks presence, not zero: tests elsewhere in the same process (the
    registry is global) may already have counted real events.
    """
    for cls in metrics.CLASSES:
        for name, labels in [
            ("shed_active", {"class": cls}),
            ("backlog_jobs", {"class": cls}),
            ("job_sojourn_seconds_count", {"class": cls}),
            *[
                ("admission_rejections_total", {"reason": r, "class": cls})
                for r in metrics.REJECTION_REASONS
            ],
            *[
                ("jobs_finished_total", {"status": st, "class": cls})
                for st in metrics.FINISHED_STATUSES
            ],
        ]:
            assert REGISTRY.get_sample_value(name, labels) is not None, (name, labels)


def test_sojourn_buckets_bound_the_slo_and_class_targets():
    for target in (1, 5, 30):  # critical SLO 1 s; targets 1 / 5 / 30 s
        assert target in metrics.SOJOURN_BUCKETS


def test_v1_metrics_remain_until_their_routes_go():
    assert "queue_depth" in families()
