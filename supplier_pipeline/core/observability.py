"""Langfuse agent observability via PydanticAI OpenTelemetry OTLP/HTTP export."""

import base64

from opentelemetry import trace
from opentelemetry.exporter.otlp.proto.http.trace_exporter import OTLPSpanExporter
from opentelemetry.sdk.resources import Resource
from opentelemetry.sdk.trace import TracerProvider
from opentelemetry.sdk.trace.export import BatchSpanProcessor
from pydantic_ai import Agent, InstrumentationSettings

from supplier_pipeline.core.config import Settings

_ACTIVE_PROVIDER: TracerProvider | None = None


def build_langfuse_otlp_config(settings: Settings) -> tuple[str, dict[str, str]]:
    """Build Langfuse OTLP trace endpoint URL and Basic Authorization header."""
    endpoint = f"{settings.langfuse_host.rstrip('/')}/api/public/otel/v1/traces"
    raw = f"{settings.langfuse_public_key}:{settings.langfuse_secret_key}".encode()
    token = base64.b64encode(raw).decode("ascii")
    return endpoint, {"Authorization": f"Basic {token}"}


def configure_observability(settings: Settings) -> bool:
    """Enable PydanticAI OTel instrumentation shipping to Langfuse; no-op if disabled."""
    global _ACTIVE_PROVIDER
    if (
        not settings.langfuse_enabled
        or not settings.langfuse_public_key
        or not settings.langfuse_secret_key
    ):
        return False

    if _ACTIVE_PROVIDER is not None:
        shutdown_observability()

    endpoint, headers = build_langfuse_otlp_config(settings)
    provider = TracerProvider(resource=Resource.create({"service.name": "supplier-pipeline"}))
    provider.add_span_processor(
        BatchSpanProcessor(OTLPSpanExporter(endpoint=endpoint, headers=headers))
    )
    Agent.instrument_all(InstrumentationSettings(tracer_provider=provider, include_content=True))
    _ACTIVE_PROVIDER = provider
    return True


def get_tracer(name: str = "supplier_pipeline") -> trace.Tracer:
    """Return active Langfuse Tracer, or a zero-overhead no-op Tracer when disabled."""
    if _ACTIVE_PROVIDER is not None:
        return _ACTIVE_PROVIDER.get_tracer(name)
    return trace.get_tracer(name)


def shutdown_observability() -> None:
    """Flush and shut down the active Langfuse OTel TracerProvider (fail-open)."""
    global _ACTIVE_PROVIDER
    Agent.instrument_all(False)
    if _ACTIVE_PROVIDER is None:
        return
    try:
        _ACTIVE_PROVIDER.force_flush()
        _ACTIVE_PROVIDER.shutdown()
    except Exception:
        pass
    finally:
        _ACTIVE_PROVIDER = None

