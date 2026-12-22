"""Structured per-stage timing and percentile telemetry for email ingestion."""

from __future__ import annotations

import contextvars
import math
from dataclasses import dataclass, field
from typing import Any


@dataclass
class StageTimings:
    """Millisecond timings for a single email or batch across all pipeline stages."""

    gmail_retrieval_ms: float = 0.0
    email_parsing_ms: float = 0.0
    attachment_retrieval_ms: float = 0.0
    seaweedfs_upload_ms: float = 0.0
    llm_extraction_ms: float = 0.0
    titan_embedding_ms: float = 0.0
    cognee_graph_ms: float = 0.0
    vector_db_write_ms: float = 0.0
    checkpoint_persist_ms: float = 0.0
    total_batch_ms: float = 0.0
    retries: int = 0
    failures: int = 0
    emails_count: int = 0


_CURRENT_TIMINGS: contextvars.ContextVar[StageTimings | None] = contextvars.ContextVar(
    "current_ingestion_timings", default=None
)


def current_timings() -> StageTimings | None:
    """Return the active ``StageTimings`` accumulator for the current async context."""
    return _CURRENT_TIMINGS.get()


def bind_timings(timings: StageTimings) -> contextvars.Token[StageTimings | None]:
    """Bind a ``StageTimings`` instance to the current async context."""
    return _CURRENT_TIMINGS.set(timings)


def reset_timings(token: contextvars.Token[StageTimings | None]) -> None:
    """Restore the previous ``StageTimings`` context."""
    _CURRENT_TIMINGS.reset(token)


def add_stage_ms(stage: str, elapsed_ms: float) -> None:
    """Accumulate ``elapsed_ms`` onto the named stage if a recorder is bound."""
    timings = _CURRENT_TIMINGS.get()
    if timings is not None and hasattr(timings, stage):
        setattr(timings, stage, getattr(timings, stage) + max(0.0, elapsed_ms))


def percentile(values: list[float], pct: float) -> float:
    """Compute the ``pct``-th percentile (0-100) using linear interpolation."""
    if not values:
        return 0.0
    ordered = sorted(values)
    if len(ordered) == 1:
        return round(ordered[0], 3)
    rank = (pct / 100.0) * (len(ordered) - 1)
    lo = math.floor(rank)
    hi = math.ceil(rank)
    if lo == hi:
        return round(ordered[lo], 3)
    frac = rank - lo
    return round(ordered[lo] + (ordered[hi] - ordered[lo]) * frac, 3)


@dataclass
class IngestionMetricsSummary:
    """Aggregated p50/p95/throughput/failure/retry stats for a provider or pipeline."""

    provider_name: str
    sample_size: int
    total_emails: int
    total_duration_ms: float
    throughput_emails_per_sec: float
    failure_count: int
    retry_count: int
    stages_p50_ms: dict[str, float] = field(default_factory=dict)
    stages_p95_ms: dict[str, float] = field(default_factory=dict)

    def to_dict(self) -> dict[str, Any]:
        return {
            "provider_name": self.provider_name,
            "sample_size": self.sample_size,
            "total_emails": self.total_emails,
            "total_duration_ms": round(self.total_duration_ms, 3),
            "throughput_emails_per_sec": round(self.throughput_emails_per_sec, 4),
            "failure_count": self.failure_count,
            "retry_count": self.retry_count,
            "stages_p50_ms": self.stages_p50_ms,
            "stages_p95_ms": self.stages_p95_ms,
        }


_STAGE_NAMES = (
    "gmail_retrieval_ms",
    "email_parsing_ms",
    "attachment_retrieval_ms",
    "seaweedfs_upload_ms",
    "llm_extraction_ms",
    "titan_embedding_ms",
    "cognee_graph_ms",
    "vector_db_write_ms",
    "checkpoint_persist_ms",
    "total_batch_ms",
)


class IngestionMetricsRecorder:
    """Collects ``StageTimings`` samples per provider and computes summary statistics."""

    def __init__(self) -> None:
        self._samples: dict[str, list[StageTimings]] = {}

    def record(self, provider_name: str, sample: StageTimings) -> None:
        self._samples.setdefault(provider_name, []).append(sample)

    def summarize(self, provider_name: str) -> IngestionMetricsSummary:
        items = self._samples.get(provider_name, [])
        total_emails = sum(s.emails_count for s in items)
        total_ms = sum(s.total_batch_ms for s in items)
        throughput = (total_emails / (total_ms / 1000.0)) if total_ms > 0 else 0.0
        p50: dict[str, float] = {}
        p95: dict[str, float] = {}
        for name in _STAGE_NAMES:
            vals = [float(getattr(s, name)) for s in items]
            p50[name] = percentile(vals, 50.0)
            p95[name] = percentile(vals, 95.0)
        return IngestionMetricsSummary(
            provider_name=provider_name,
            sample_size=len(items),
            total_emails=total_emails,
            total_duration_ms=total_ms,
            throughput_emails_per_sec=throughput,
            failure_count=sum(s.failures for s in items),
            retry_count=sum(s.retries for s in items),
            stages_p50_ms=p50,
            stages_p95_ms=p95,
        )
