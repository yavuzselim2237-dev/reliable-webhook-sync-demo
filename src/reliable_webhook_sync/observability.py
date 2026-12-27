"""Structured JSON observability logging and in-process metrics aggregation."""
from __future__ import annotations

from dataclasses import asdict, dataclass, field
from datetime import datetime, timezone
import json
from typing import Any, Callable, TextIO


class JsonLogEmitter:
    """
    Emits single-line structured JSON log records for every webhook lifecycle transition.

    Never logs raw HMAC signing secrets or full unredacted credential headers.
    """

    def __init__(
        self,
        *,
        stream: TextIO | None = None,
        sink: Callable[[dict[str, Any]], None] | None = None,
        keep_in_memory: bool = True,
        max_memory_records: int = 2000,
    ) -> None:
        self._stream = stream
        self._sink = sink
        self._keep_in_memory = keep_in_memory
        self._max_memory_records = max_memory_records
        self.records: list[dict[str, Any]] = []

    def emit(
        self,
        *,
        level: str,
        event: str,
        tenant_id: str,
        event_id: str,
        status: str,
        latency_ms: float | None = None,
        attempts: int = 0,
        repaired_fields: list[str] | None = None,
        errors: list[str] | None = None,
        extra: dict[str, Any] | None = None,
        now_ts: float | None = None,
    ) -> dict[str, Any]:
        ts_iso = (
            datetime.fromtimestamp(now_ts, tz=timezone.utc).isoformat()
            if now_ts is not None
            else datetime.now(tz=timezone.utc).isoformat()
        )
        record: dict[str, Any] = {
            "ts": ts_iso,
            "level": level,
            "component": "reliable-webhook-sync",
            "event": event,
            "tenant_id": tenant_id,
            "event_id": event_id,
            "status": status,
            "attempts": attempts,
        }
        if latency_ms is not None:
            record["latency_ms"] = round(latency_ms, 3)
        if repaired_fields:
            record["repaired_fields"] = list(repaired_fields)
        if errors:
            record["errors"] = list(errors)
        if extra:
            record["extra"] = dict(extra)

        if self._keep_in_memory:
            self.records.append(record)
            if len(self.records) > self._max_memory_records:
                self.records = self.records[-self._max_memory_records :]
        if self._stream is not None:
            self._stream.write(json.dumps(record, sort_keys=True) + "\n")
            self._stream.flush()
        if self._sink is not None:
            self._sink(record)
        return record


@dataclass
class MetricsSnapshot:
    """Point-in-time observability summary combining persistent DB state and runtime counters."""

    total_ingested_requests: int = 0
    status_counts: dict[str, int] = field(default_factory=dict)
    persisted_events_total: int = 0
    persisted_events_by_status: dict[str, int] = field(default_factory=dict)
    dead_letter_pending: int = 0
    dead_letter_replayed: int = 0
    schema_quarantine_total: int = 0
    replay_audit_total: int = 0
    replay_success_total: int = 0
    replay_failed_total: int = 0
    avg_ingest_latency_ms: float = 0.0
    p95_ingest_latency_ms: float = 0.0

    def to_dict(self) -> dict[str, Any]:
        return asdict(self)
