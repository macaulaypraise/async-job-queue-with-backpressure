"""Traceparent round trip and span links, with an in-memory exporter."""

import re
from collections.abc import Iterator

import pytest
from opentelemetry.sdk.trace import TracerProvider
from opentelemetry.sdk.trace.export.in_memory_span_exporter import (
    InMemorySpanExporter,
)

from app.config import get_settings
from app.core import telemetry

TRACEPARENT = re.compile(r"^00-[0-9a-f]{32}-[0-9a-f]{16}-[0-9a-f]{2}$")


@pytest.fixture
def spans() -> Iterator[tuple[TracerProvider, InMemorySpanExporter]]:
    exporter = InMemorySpanExporter()
    provider = telemetry.setup("test", exporter=exporter, set_global=False)
    assert provider is not None
    yield provider, exporter
    telemetry.shutdown()


def test_tracing_is_off_unless_enabled():
    settings = get_settings().model_copy(update={"tracing_enabled": False})
    assert telemetry.setup("api", settings=settings, set_global=False) is None


def test_the_resource_names_the_service(spans):
    provider, _ = spans
    assert provider.resource.attributes["service.name"] == "test"


def test_inject_outside_a_span_is_none(spans):
    assert telemetry.inject() is None


def test_inject_is_the_current_span(spans):
    with telemetry.tracer().start_as_current_span("submit") as span:
        tp = telemetry.inject()
    ctx = span.get_span_context()
    assert tp is not None and TRACEPARENT.match(tp)
    # Flags come from the SDK: sampled, plus the W3C level-2 random-id bit.
    assert tp == f"00-{ctx.trace_id:032x}-{ctx.span_id:016x}-{ctx.trace_flags:02x}"
    assert ctx.trace_flags.sampled
    assert len(tp) <= 64  # fits jobs.trace_parent


def test_extract_continues_the_trace(spans):
    _, exporter = spans
    with telemetry.tracer().start_as_current_span("submit") as submit:
        tp = telemetry.inject()
    parent = telemetry.extract(tp)
    with telemetry.tracer().start_as_current_span("child", context=parent):
        pass
    child = exporter.get_finished_spans()[-1]
    assert child.context.trace_id == submit.get_span_context().trace_id
    assert child.parent.span_id == submit.get_span_context().span_id


ZERO_IDS = "00-" + "0" * 32 + "-" + "0" * 16 + "-01"


@pytest.mark.parametrize("bad", [None, "", "not-a-traceparent", ZERO_IDS])
def test_missing_or_bad_traceparent_starts_a_new_trace(spans, bad):
    assert telemetry.links_for(bad) == []
    with telemetry.tracer().start_as_current_span("x", context=telemetry.extract(bad)):
        pass
    assert spans[1].get_finished_spans()[-1].parent is None


def test_worker_span_links_back_to_submit(spans):
    _, exporter = spans
    with telemetry.tracer().start_as_current_span("submit") as submit:
        tp = telemetry.inject()
    with telemetry.tracer().start_as_current_span(
        "run", context=telemetry.extract(None), links=telemetry.links_for(tp)
    ):
        pass
    run = exporter.get_finished_spans()[-1]
    assert run.parent is None  # its own trace
    assert run.context.trace_id != submit.get_span_context().trace_id
    [link] = run.links
    assert link.context.span_id == submit.get_span_context().span_id


def test_tracer_without_setup_is_a_no_op():
    telemetry.shutdown()
    with telemetry.tracer().start_as_current_span("x"):
        assert telemetry.inject() is None
