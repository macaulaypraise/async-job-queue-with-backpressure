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


def test_class_series_start_at_zero_for_every_class():
    for cls in metrics.CLASSES:
        assert REGISTRY.get_sample_value("shed_active", {"class": cls}) == 0
        assert (
            REGISTRY.get_sample_value(
                "admission_rejections_total", {"reason": "overloaded", "class": cls}
            )
            == 0
        )
        assert (
            REGISTRY.get_sample_value("job_sojourn_seconds_count", {"class": cls}) == 0
        )


def test_sojourn_buckets_bound_the_slo_and_class_targets():
    for target in (1, 5, 30):  # critical SLO 1 s; targets 1 / 5 / 30 s
        assert target in metrics.SOJOURN_BUCKETS


def test_v1_metrics_remain_until_their_routes_go():
    assert "queue_depth" in families()
