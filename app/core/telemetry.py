"""Tracing: one provider per process, and a traceparent that rides on the job.

The API stores inject()'s traceparent on the job row. The worker cannot be a
child of the submit span (submit ended long ago, and a job may run several
times), so it starts its own trace and links back with links_for().
"""

from __future__ import annotations

from opentelemetry import trace
from opentelemetry.context import Context
from opentelemetry.sdk.resources import SERVICE_NAME, Resource
from opentelemetry.sdk.trace import TracerProvider
from opentelemetry.sdk.trace.export import (
    BatchSpanProcessor,
    SimpleSpanProcessor,
    SpanExporter,
)
from opentelemetry.trace import Link, Tracer
from opentelemetry.trace.propagation.tracecontext import TraceContextTextMapPropagator

from app.config import Settings, get_settings

TRACER_NAME = "ajqb"
EXPORT_TIMEOUT_S = 2
_propagator = TraceContextTextMapPropagator()
_provider: TracerProvider | None = None


def setup(
    service: str,
    *,
    settings: Settings | None = None,
    exporter: SpanExporter | None = None,
    set_global: bool = True,
) -> TracerProvider | None:
    """Build the provider for this process. None when tracing is off.

    Pass `exporter` in tests: spans are exported synchronously to it,
    whatever the settings say.
    """
    global _provider
    settings = settings or get_settings()
    if exporter is None and not settings.tracing_enabled:
        return None

    provider = TracerProvider(resource=Resource.create({SERVICE_NAME: service}))
    if exporter is not None:
        provider.add_span_processor(SimpleSpanProcessor(exporter))
    else:
        from opentelemetry.exporter.otlp.proto.http.trace_exporter import (
            OTLPSpanExporter,
        )

        endpoint = settings.otel_exporter_otlp_endpoint.rstrip("/") + "/v1/traces"
        # A short timeout bounds the export retries, so shutdown with the
        # collector down takes ~2 s instead of ~8 s. Tracing is best-effort.
        exporter = OTLPSpanExporter(endpoint, timeout=EXPORT_TIMEOUT_S)
        provider.add_span_processor(BatchSpanProcessor(exporter))

    _provider = provider
    if set_global:
        trace.set_tracer_provider(provider)
    return provider


def shutdown() -> None:
    """Flush and stop the exporter. Call from the process's shutdown hook."""
    global _provider
    if _provider is not None:
        _provider.shutdown()
        _provider = None


def tracer() -> Tracer:
    """The process tracer; a no-op tracer when setup() was not called."""
    provider = _provider or trace.get_tracer_provider()
    return provider.get_tracer(TRACER_NAME)


def inject() -> str | None:
    """The current span as a W3C traceparent, or None outside a span."""
    carrier: dict[str, str] = {}
    _propagator.inject(carrier)
    return carrier.get("traceparent")


def extract(traceparent: str | None) -> Context:
    """A context whose parent is `traceparent`; empty if it is missing or bad."""
    if not traceparent:
        return Context()
    return _propagator.extract({"traceparent": traceparent})


def links_for(traceparent: str | None) -> list[Link]:
    """A link to the submitting span, for a worker span in its own trace."""
    ctx = trace.get_current_span(extract(traceparent)).get_span_context()
    return [Link(ctx)] if ctx.is_valid else []
