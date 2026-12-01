"""CleanroomGuard AI streaming telemetry producer and environment utilities."""

from __future__ import annotations

from typing import Any

__all__ = [
    "BATCH_CONTEXT_TOPIC",
    "CLEANROOM_LINES",
    "TELEMETRY_TOPIC",
    "TelemetryStreamGenerator",
    "build_batch_context_records",
    "has_confluent_kafka_creds",
    "load_ai4i_dataset",
    "normalize_mode",
]


def __getattr__(name: str) -> Any:
    if name in __all__:
        from producer import stream_telemetry

        return getattr(stream_telemetry, name)
    raise AttributeError(f"module {__name__!r} has no attribute {name!r}")
