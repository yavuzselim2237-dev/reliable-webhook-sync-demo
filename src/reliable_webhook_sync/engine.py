"""Core Webhook Sync Engine: HMAC auth, idempotency, schema repair, retries, DLQ & observability."""
from __future__ import annotations

from dataclasses import asdict, dataclass, field
from datetime import datetime, timezone
import json
from pathlib import Path
import time
from typing import Any, Callable

from .config import MAX_PAYLOAD_BYTES, SyncConfig
from .observability import JsonLogEmitter, MetricsSnapshot
from .schema import normalize_and_validate_order_payload
from .security import (
    compute_payload_sha256,
    validate_raw_payload_limits,
    verify_hmac_signature,
)
from .storage import SQLiteSyncStore

DownstreamSink = Callable[[dict[str, Any]], tuple[bool, str]]


@dataclass(frozen=True)
class RetryPolicy:
    """Deterministic exponential backoff policy with upper bound cap."""

    max_attempts: int = 3
    base_backoff_seconds: float = 5.0
    max_backoff_seconds: float = 300.0

    def __enter__(self) -> "WebhookSyncEngine":
        self.store.open_session()
        return self

    def __exit__(self, exc_type: Any, exc: Any, tb: Any) -> None:
        self.store.close()

    def close(self) -> None:
        self.store.close()

    def compute_backoff_seconds(self, attempt: int) -> float:
        exponent = max(0, int(attempt) - 1)
        return min(self.base_backoff_seconds * (2**exponent), self.max_backoff_seconds)


@dataclass
class WebhookSyncResult:
    """Structured outcome returned by ingestion and DLQ replay operations."""

    tenant_id: str
    event_id: str
    status: str
    repaired_fields: list[str] = field(default_factory=list)
    errors: list[str] = field(default_factory=list)
    attempts: int = 0
    next_retry_at: float | None = None
    normalized_order: dict[str, Any] | None = None
    payload_sha256: str | None = None

    def to_dict(self) -> dict[str, Any]:
        return asdict(self)


class WebhookSyncEngine:
    """
    Production-grade standalone webhook synchronization engine.

    Pipeline stages:
      1. Input, payload size (<= 256 KiB), and NUL-byte guardrails.
      2. Constant-time HMAC-SHA256 verification and replay-window protection (default 300s).
      3. Tenant-scoped SHA-256 idempotency check (`DUPLICATE_SUPPRESSED` vs `PAYLOAD_CONFLICT`).
      4. v1/v2 schema validation, deterministic Decimal normalization, benign repair, or
         fail-closed `schema_quarantine`.
      5. Injectable downstream sink delivery with exponential backoff retries, Dead Letter
         Queue (DLQ) transition on attempt exhaustion, and audited operator replay.
    """

    def __init__(
        self,
        *,
        db_path: Path | str,
        signing_secret: str,
        downstream_sink: DownstreamSink | None = None,
        max_skew_seconds: int = 300,
        max_attempts: int = 3,
        base_backoff_seconds: float = 5.0,
        max_backoff_seconds: float = 300.0,
        max_payload_bytes: int = MAX_PAYLOAD_BYTES,
        logger: JsonLogEmitter | None = None,
    ) -> None:
        self.config = SyncConfig(
            db_path=Path(db_path),
            signing_secret=signing_secret,
            max_skew_seconds=max_skew_seconds,
            max_attempts=max_attempts,
            base_backoff_seconds=base_backoff_seconds,
            max_backoff_seconds=max_backoff_seconds,
            max_payload_bytes=max_payload_bytes,
        )
        self.store = SQLiteSyncStore(self.config.db_path)
        self.retry_policy = RetryPolicy(
            max_attempts=self.config.max_attempts,
            base_backoff_seconds=self.config.base_backoff_seconds,
            max_backoff_seconds=self.config.max_backoff_seconds,
        )
        self._downstream_sink: DownstreamSink = downstream_sink or (
            lambda _order: (True, "SIMULATED_DOWNSTREAM_ACK")
        )
        self.logger = logger or JsonLogEmitter()
        self._request_status_counts: dict[str, int] = {}
        self._ingest_latencies_ms: list[float] = []

    @classmethod
    def from_config(
        cls,
        config: SyncConfig,
        *,
        downstream_sink: DownstreamSink | None = None,
        logger: JsonLogEmitter | None = None,
    ) -> "WebhookSyncEngine":
        return cls(
            db_path=config.db_path,
            signing_secret=config.signing_secret,
            downstream_sink=downstream_sink,
            max_skew_seconds=config.max_skew_seconds,
            max_attempts=config.max_attempts,
            base_backoff_seconds=config.base_backoff_seconds,
            max_backoff_seconds=config.max_backoff_seconds,
            max_payload_bytes=config.max_payload_bytes,
            logger=logger,
        )

    def __enter__(self) -> "WebhookSyncEngine":
        self.store.open_session()
        return self

    def __exit__(self, exc_type: Any, exc: Any, tb: Any) -> None:
        self.store.close()

    def close(self) -> None:
        self.store.close()

    def compute_backoff_seconds(self, attempt: int) -> float:
        return self.retry_policy.compute_backoff_seconds(attempt)

    def _record_ingest_telemetry(
        self,
        result: WebhookSyncResult,
        *,
        started_perf: float,
        now_ts: float,
        log_event: str = "webhook.ingest",
    ) -> WebhookSyncResult:
        latency_ms = (time.perf_counter() - started_perf) * 1000.0
        self._request_status_counts[result.status] = self._request_status_counts.get(result.status, 0) + 1
        self._ingest_latencies_ms.append(latency_ms)
        if len(self._ingest_latencies_ms) > 5000:
            self._ingest_latencies_ms = self._ingest_latencies_ms[-5000:]

        level = "INFO"
        if result.status in {"AUTH_REJECTED", "PAYLOAD_CONFLICT", "SCHEMA_QUARANTINED", "REJECTED_INVALID"}:
            level = "WARN"
        elif result.status in {"RETRY_SCHEDULED", "DEAD_LETTERED"}:
            level = "ERROR"

        self.logger.emit(
            level=level,
            event=log_event,
            tenant_id=result.tenant_id,
            event_id=result.event_id,
            status=result.status,
            latency_ms=latency_ms,
            attempts=result.attempts,
            repaired_fields=result.repaired_fields,
            errors=result.errors,
            extra={"next_retry_at": result.next_retry_at} if result.next_retry_at is not None else None,
            now_ts=now_ts,
        )
        return result

    def ingest_webhook(
        self,
        *,
        tenant_id: str,
        event_id: str,
        raw_body: bytes | str,
        signature: Any,
        timestamp: Any,
        now: float | None = None,
    ) -> WebhookSyncResult:
        started_perf = time.perf_counter()
        now_ts = time.time() if now is None else float(now)
        now_iso = datetime.fromtimestamp(now_ts, tz=timezone.utc).isoformat()
        body_bytes = raw_body.encode("utf-8") if isinstance(raw_body, str) else raw_body

        if not tenant_id or not isinstance(tenant_id, str) or not tenant_id.strip():
            return self._record_ingest_telemetry(
                WebhookSyncResult(
                    tenant_id=str(tenant_id or ""),
                    event_id=str(event_id or ""),
                    status="REJECTED_INVALID",
                    errors=["tenant_id and event_id are required"],
                ),
                started_perf=started_perf,
                now_ts=now_ts,
            )
        if not event_id or not isinstance(event_id, str) or not event_id.strip():
            return self._record_ingest_telemetry(
                WebhookSyncResult(
                    tenant_id=tenant_id,
                    event_id=str(event_id or ""),
                    status="REJECTED_INVALID",
                    errors=["tenant_id and event_id are required"],
                ),
                started_perf=started_perf,
                now_ts=now_ts,
            )

        limit_err = validate_raw_payload_limits(body_bytes, max_payload_bytes=self.config.max_payload_bytes)
        if limit_err is not None:
            return self._record_ingest_telemetry(
                WebhookSyncResult(
                    tenant_id=tenant_id,
                    event_id=event_id,
                    status="REJECTED_INVALID",
                    errors=[limit_err],
                ),
                started_perf=started_perf,
                now_ts=now_ts,
            )

        auth_err = verify_hmac_signature(
            signing_secret=self.config.signing_secret,
            raw_body=body_bytes,
            signature=signature,
            timestamp=timestamp,
            now_ts=now_ts,
            max_skew_seconds=self.config.max_skew_seconds,
        )
        if auth_err is not None:
            return self._record_ingest_telemetry(
                WebhookSyncResult(
                    tenant_id=tenant_id,
                    event_id=event_id,
                    status="AUTH_REJECTED",
                    errors=[auth_err],
                ),
                started_perf=started_perf,
                now_ts=now_ts,
            )

        payload_sha = compute_payload_sha256(body_bytes)
        with self.store.connection() as conn:
            existing = conn.execute(
                "SELECT payload_sha256, status, normalized_json, attempts FROM events WHERE tenant_id = ? AND event_id = ?",
                (tenant_id, event_id),
            ).fetchone()
            if existing is not None:
                if existing["payload_sha256"] != payload_sha:
                    return self._record_ingest_telemetry(
                        WebhookSyncResult(
                            tenant_id=tenant_id,
                            event_id=event_id,
                            status="PAYLOAD_CONFLICT",
                            errors=["Duplicate event_id received with conflicting SHA-256 payload digest"],
                            payload_sha256=payload_sha,
                        ),
                        started_perf=started_perf,
                        now_ts=now_ts,
                    )
                norm = json.loads(existing["normalized_json"]) if existing["normalized_json"] else None
                return self._record_ingest_telemetry(
                    WebhookSyncResult(
                        tenant_id=tenant_id,
                        event_id=event_id,
                        status="DUPLICATE_SUPPRESSED",
                        attempts=int(existing["attempts"]),
                        normalized_order=norm,
                        payload_sha256=payload_sha,
                    ),
                    started_perf=started_perf,
                    now_ts=now_ts,
                )

            try:
                parsed = json.loads(body_bytes.decode("utf-8"))
            except (UnicodeDecodeError, json.JSONDecodeError) as exc:
                err_msg = f"Malformed JSON: {exc}"
                conn.execute(
                    "INSERT INTO schema_quarantine (tenant_id, event_id, raw_payload, reasons_json, created_at) "
                    "VALUES (?, ?, ?, ?, ?)",
                    (
                        tenant_id,
                        event_id,
                        body_bytes.decode("utf-8", errors="replace")[:4000],
                        json.dumps([err_msg]),
                        now_iso,
                    ),
                )
                conn.execute(
                    "INSERT INTO events (tenant_id, event_id, payload_sha256, status, normalized_json, attempts, last_error, updated_at) "
                    "VALUES (?, ?, ?, 'SCHEMA_QUARANTINED', NULL, 0, ?, ?)",
                    (tenant_id, event_id, payload_sha, err_msg, now_iso),
                )
                conn.commit()
                return self._record_ingest_telemetry(
                    WebhookSyncResult(
                        tenant_id=tenant_id,
                        event_id=event_id,
                        status="SCHEMA_QUARANTINED",
                        errors=[err_msg],
                        payload_sha256=payload_sha,
                    ),
                    started_perf=started_perf,
                    now_ts=now_ts,
                )

            normalized, repaired, schema_errs = normalize_and_validate_order_payload(parsed)
            if schema_errs or normalized is None:
                conn.execute(
                    "INSERT INTO schema_quarantine (tenant_id, event_id, raw_payload, reasons_json, created_at) "
                    "VALUES (?, ?, ?, ?, ?)",
                    (tenant_id, event_id, json.dumps(parsed)[:4000], json.dumps(schema_errs), now_iso),
                )
                conn.execute(
                    "INSERT INTO events (tenant_id, event_id, payload_sha256, status, normalized_json, attempts, last_error, updated_at) "
                    "VALUES (?, ?, ?, 'SCHEMA_QUARANTINED', NULL, 0, ?, ?)",
                    (tenant_id, event_id, payload_sha, "; ".join(schema_errs), now_iso),
                )
                conn.commit()
                return self._record_ingest_telemetry(
                    WebhookSyncResult(
                        tenant_id=tenant_id,
                        event_id=event_id,
                        status="SCHEMA_QUARANTINED",
                        repaired_fields=repaired,
                        errors=schema_errs,
                        payload_sha256=payload_sha,
                    ),
                    started_perf=started_perf,
                    now_ts=now_ts,
                )

            ok, detail = self._downstream_sink(normalized)
            if ok:
                conn.execute(
                    "INSERT INTO events (tenant_id, event_id, payload_sha256, status, normalized_json, attempts, updated_at) "
                    "VALUES (?, ?, ?, 'SYNCED', ?, 1, ?)",
                    (tenant_id, event_id, payload_sha, json.dumps(normalized), now_iso),
                )
                conn.commit()
                return self._record_ingest_telemetry(
                    WebhookSyncResult(
                        tenant_id=tenant_id,
                        event_id=event_id,
                        status="SYNCED",
                        repaired_fields=repaired,
                        attempts=1,
                        normalized_order=normalized,
                        payload_sha256=payload_sha,
                    ),
                    started_perf=started_perf,
                    now_ts=now_ts,
                )

            attempts = 1
            if attempts >= self.retry_policy.max_attempts:
                conn.execute(
                    "INSERT INTO events (tenant_id, event_id, payload_sha256, status, normalized_json, attempts, last_error, updated_at) "
                    "VALUES (?, ?, ?, 'DEAD_LETTERED', ?, ?, ?, ?)",
                    (tenant_id, event_id, payload_sha, json.dumps(normalized), attempts, detail, now_iso),
                )
                conn.execute(
                    "INSERT OR REPLACE INTO dead_letter_queue (tenant_id, event_id, normalized_json, attempts, failure_reason, status, created_at) "
                    "VALUES (?, ?, ?, ?, ?, 'PENDING_REPLAY', ?)",
                    (tenant_id, event_id, json.dumps(normalized), attempts, detail, now_iso),
                )
                conn.commit()
                return self._record_ingest_telemetry(
                    WebhookSyncResult(
                        tenant_id=tenant_id,
                        event_id=event_id,
                        status="DEAD_LETTERED",
                        repaired_fields=repaired,
                        errors=[detail],
                        attempts=attempts,
                        normalized_order=normalized,
                        payload_sha256=payload_sha,
                    ),
                    started_perf=started_perf,
                    now_ts=now_ts,
                )

            next_retry = now_ts + self.compute_backoff_seconds(attempts)
            conn.execute(
                "INSERT INTO events (tenant_id, event_id, payload_sha256, status, normalized_json, attempts, next_retry_at, last_error, updated_at) "
                "VALUES (?, ?, ?, 'RETRY_SCHEDULED', ?, ?, ?, ?, ?)",
                (tenant_id, event_id, payload_sha, json.dumps(normalized), attempts, next_retry, detail, now_iso),
            )
            conn.commit()
            return self._record_ingest_telemetry(
                WebhookSyncResult(
                    tenant_id=tenant_id,
                    event_id=event_id,
                    status="RETRY_SCHEDULED",
                    repaired_fields=repaired,
                    errors=[detail],
                    attempts=attempts,
                    next_retry_at=next_retry,
                    normalized_order=normalized,
                    payload_sha256=payload_sha,
                ),
                started_perf=started_perf,
                now_ts=now_ts,
            )

    def process_retries(self, *, now: float | None = None) -> dict[str, int]:
        """Execute all due retry attempts whose backoff window has elapsed."""
        now_ts = time.time() if now is None else float(now)
        now_iso = datetime.fromtimestamp(now_ts, tz=timezone.utc).isoformat()
        counts = {"synced": 0, "rescheduled": 0, "dead_lettered": 0}
        with self.store.connection() as conn:
            due = conn.execute(
                "SELECT tenant_id, event_id, normalized_json, attempts "
                "FROM events WHERE status = 'RETRY_SCHEDULED' AND next_retry_at <= ? "
                "ORDER BY next_retry_at ASC",
                (now_ts,),
            ).fetchall()
            for row in due:
                order = json.loads(row["normalized_json"])
                attempts = int(row["attempts"]) + 1
                ok, detail = self._downstream_sink(order)
                if ok:
                    conn.execute(
                        "UPDATE events SET status = 'SYNCED', attempts = ?, next_retry_at = NULL, last_error = NULL, updated_at = ? "
                        "WHERE tenant_id = ? AND event_id = ?",
                        (attempts, now_iso, row["tenant_id"], row["event_id"]),
                    )
                    counts["synced"] += 1
                    self.logger.emit(
                        level="INFO",
                        event="webhook.retry",
                        tenant_id=row["tenant_id"],
                        event_id=row["event_id"],
                        status="SYNCED",
                        attempts=attempts,
                        now_ts=now_ts,
                    )
                elif attempts >= self.retry_policy.max_attempts:
                    conn.execute(
                        "UPDATE events SET status = 'DEAD_LETTERED', attempts = ?, next_retry_at = NULL, last_error = ?, updated_at = ? "
                        "WHERE tenant_id = ? AND event_id = ?",
                        (attempts, detail, now_iso, row["tenant_id"], row["event_id"]),
                    )
                    conn.execute(
                        "INSERT OR REPLACE INTO dead_letter_queue (tenant_id, event_id, normalized_json, attempts, failure_reason, status, created_at) "
                        "VALUES (?, ?, ?, ?, ?, 'PENDING_REPLAY', ?)",
                        (row["tenant_id"], row["event_id"], row["normalized_json"], attempts, detail, now_iso),
                    )
                    counts["dead_lettered"] += 1
                    self.logger.emit(
                        level="ERROR",
                        event="webhook.dlq_transition",
                        tenant_id=row["tenant_id"],
                        event_id=row["event_id"],
                        status="DEAD_LETTERED",
                        attempts=attempts,
                        errors=[detail],
                        now_ts=now_ts,
                    )
                else:
                    next_retry = now_ts + self.compute_backoff_seconds(attempts)
                    conn.execute(
                        "UPDATE events SET attempts = ?, next_retry_at = ?, last_error = ?, updated_at = ? "
                        "WHERE tenant_id = ? AND event_id = ?",
                        (attempts, next_retry, detail, now_iso, row["tenant_id"], row["event_id"]),
                    )
                    counts["rescheduled"] += 1
                    self.logger.emit(
                        level="WARN",
                        event="webhook.retry",
                        tenant_id=row["tenant_id"],
                        event_id=row["event_id"],
                        status="RETRY_SCHEDULED",
                        attempts=attempts,
                        errors=[detail],
                        extra={"next_retry_at": next_retry},
                        now_ts=now_ts,
                    )
            conn.commit()
        return counts

    def replay_dead_letter(
        self,
        *,
        tenant_id: str,
        event_id: str,
        now: float | None = None,
    ) -> WebhookSyncResult:
        """Replay a single Dead Letter Queue entry and append an immutable replay_audit record."""
        now_ts = time.time() if now is None else float(now)
        now_iso = datetime.fromtimestamp(now_ts, tz=timezone.utc).isoformat()
        with self.store.connection() as conn:
            dlq = conn.execute(
                "SELECT normalized_json, attempts, status FROM dead_letter_queue WHERE tenant_id = ? AND event_id = ?",
                (tenant_id, event_id),
            ).fetchone()
            if dlq is None:
                res = WebhookSyncResult(
                    tenant_id=tenant_id,
                    event_id=event_id,
                    status="REJECTED_INVALID",
                    errors=["Dead-letter record not found"],
                )
                self.logger.emit(
                    level="WARN",
                    event="webhook.dlq_replay",
                    tenant_id=tenant_id,
                    event_id=event_id,
                    status=res.status,
                    errors=res.errors,
                    now_ts=now_ts,
                )
                return res

            if dlq["status"] == "REPLAYED":
                order = json.loads(dlq["normalized_json"])
                res = WebhookSyncResult(
                    tenant_id=tenant_id,
                    event_id=event_id,
                    status="DUPLICATE_SUPPRESSED",
                    attempts=int(dlq["attempts"]),
                    normalized_order=order,
                )
                self.logger.emit(
                    level="INFO",
                    event="webhook.dlq_replay",
                    tenant_id=tenant_id,
                    event_id=event_id,
                    status=res.status,
                    attempts=res.attempts,
                    now_ts=now_ts,
                )
                return res

            order = json.loads(dlq["normalized_json"])
            ok, detail = self._downstream_sink(order)
            attempts = int(dlq["attempts"]) + 1
            if ok:
                conn.execute(
                    "UPDATE dead_letter_queue SET status = 'REPLAYED', attempts = ?, replayed_at = ? "
                    "WHERE tenant_id = ? AND event_id = ?",
                    (attempts, now_iso, tenant_id, event_id),
                )
                conn.execute(
                    "UPDATE events SET status = 'SYNCED', attempts = ?, last_error = NULL, updated_at = ? "
                    "WHERE tenant_id = ? AND event_id = ?",
                    (attempts, now_iso, tenant_id, event_id),
                )
                conn.execute(
                    "INSERT INTO replay_audit (tenant_id, event_id, outcome, detail, replayed_at) "
                    "VALUES (?, ?, 'SYNCED', ?, ?)",
                    (tenant_id, event_id, detail, now_iso),
                )
                conn.commit()
                res = WebhookSyncResult(
                    tenant_id=tenant_id,
                    event_id=event_id,
                    status="SYNCED",
                    attempts=attempts,
                    normalized_order=order,
                )
                self.logger.emit(
                    level="INFO",
                    event="webhook.dlq_replay",
                    tenant_id=tenant_id,
                    event_id=event_id,
                    status="SYNCED",
                    attempts=attempts,
                    now_ts=now_ts,
                )
                return res

            conn.execute(
                "UPDATE dead_letter_queue SET attempts = ?, failure_reason = ? WHERE tenant_id = ? AND event_id = ?",
                (attempts, detail, tenant_id, event_id),
            )
            conn.execute(
                "INSERT INTO replay_audit (tenant_id, event_id, outcome, detail, replayed_at) "
                "VALUES (?, ?, 'FAILED', ?, ?)",
                (tenant_id, event_id, detail, now_iso),
            )
            conn.commit()
            res = WebhookSyncResult(
                tenant_id=tenant_id,
                event_id=event_id,
                status="DEAD_LETTERED",
                errors=[detail],
                attempts=attempts,
                normalized_order=order,
            )
            self.logger.emit(
                level="ERROR",
                event="webhook.dlq_replay",
                tenant_id=tenant_id,
                event_id=event_id,
                status="DEAD_LETTERED",
                attempts=attempts,
                errors=[detail],
                now_ts=now_ts,
            )
            return res

    def replay_all_pending_dead_letters(
        self,
        *,
        tenant_id: str | None = None,
        now: float | None = None,
    ) -> dict[str, int]:
        """Batch-replay all `PENDING_REPLAY` dead-letter entries."""
        pending = self.store.list_dead_letters(status="PENDING_REPLAY", tenant_id=tenant_id)
        summary = {"attempted": 0, "synced": 0, "failed": 0}
        for row in pending:
            summary["attempted"] += 1
            res = self.replay_dead_letter(
                tenant_id=row["tenant_id"],
                event_id=row["event_id"],
                now=now,
            )
            if res.status == "SYNCED":
                summary["synced"] += 1
            else:
                summary["failed"] += 1
        return summary

    def get_counts(self) -> dict[str, int]:
        return self.store.get_counts()

    def get_metrics_summary(self) -> MetricsSnapshot:
        """Build a point-in-time observability snapshot combining DB counts and runtime latencies."""
        counts = self.store.get_counts()
        status_breakdown = self.store.get_event_status_breakdown()
        latencies = sorted(self._ingest_latencies_ms)
        avg_ms = sum(latencies) / len(latencies) if latencies else 0.0
        if latencies:
            p95_idx = min(len(latencies) - 1, int(round(0.95 * (len(latencies) - 1))))
            p95_ms = latencies[p95_idx]
        else:
            p95_ms = 0.0

        return MetricsSnapshot(
            total_ingested_requests=sum(self._request_status_counts.values()),
            status_counts=dict(self._request_status_counts),
            persisted_events_total=counts["events"],
            persisted_events_by_status=status_breakdown,
            dead_letter_pending=counts["dead_letter_pending"],
            dead_letter_replayed=counts["dead_letter_replayed"],
            schema_quarantine_total=counts["schema_quarantine"],
            replay_audit_total=counts["replay_audit"],
            replay_success_total=counts["replay_success"],
            replay_failed_total=counts["replay_failed"],
            avg_ingest_latency_ms=round(avg_ms, 3),
            p95_ingest_latency_ms=round(p95_ms, 3),
        )

    def get_health_status(self) -> dict[str, Any]:
        counts = self.store.get_counts()
        return {
            "service": "reliable-webhook-sync",
            "status": "ok",
            "storage_engine": "sqlite-wal",
            "dead_letter_pending": counts["dead_letter_pending"],
            "schema_quarantine_total": counts["schema_quarantine"],
        }
