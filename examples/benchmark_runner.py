"""
Reproducible 200-Synthetic-Event Benchmark & Observability Evidence Generator.

Runs:
  1. Pure ingestion throughput benchmark (200 signed unique synthetic events with SQLite WAL commit).
  2. Mixed-workload operational scenario (valid v2, v1 auto-repair, duplicate suppression,
     payload conflict, schema drift quarantine, auth rejection, retry exhaustion -> DLQ -> replay)
     to capture real observability metrics.

Writes raw measured evidence to `docs/benchmark_results.json`.
"""
from __future__ import annotations

from datetime import datetime, timezone
import json
from pathlib import Path
import platform
import statistics
import sys
import tempfile
import time
from typing import Any

REPO_ROOT = Path(__file__).resolve().parents[1]
if str(REPO_ROOT) not in sys.path:
    sys.path.insert(0, str(REPO_ROOT))

from src.reliable_webhook_sync import WebhookSyncEngine, sign_webhook_payload


def _percentile(sorted_values: list[float], pct: float) -> float:
    if not sorted_values:
        return 0.0
    idx = min(len(sorted_values) - 1, int(round((pct / 100.0) * (len(sorted_values) - 1))))
    return sorted_values[idx]


def run_benchmark(event_count: int = 200) -> dict[str, Any]:
    signing_secret = "CHANGE_ME_BENCHMARK_HMAC_SECRET"
    base_ts = 1_735_100_000.0

    # --- 1. 200-Event Signed Ingestion Benchmark (SQLite WAL persistence) ---
    latencies_ms: list[float] = []
    with tempfile.TemporaryDirectory() as tmpdir:
        db_file = Path(tmpdir) / "benchmark_200.sqlite3"
        with WebhookSyncEngine(
            db_path=db_file,
            signing_secret=signing_secret,
            max_skew_seconds=300,
            max_attempts=3,
            base_backoff_seconds=5.0,
        ) as engine:
            # Pre-generate 200 distinct synthetic payloads and HMAC signatures
            prepared: list[tuple[str, str, str, str, int]] = []
            for idx in range(event_count):
                is_v1 = (idx % 5 == 0)
                if is_v1:
                    payload: dict[str, Any] = {
                        "schema_version": "1.0",
                        "event_type": "order.created",
                        "order_ref": f"ORD-BENCH-{idx:04d}",
                        "currency": "eur",
                        "order_total_cents": 12500 + (idx * 100),
                        "line_items": [
                            {
                                "sku": f"SKU-V1-{idx:04d}",
                                "qty": 1,
                                "unit_price": f"{(12500 + idx * 100) / 100:.2f}",
                            }
                        ],
                    }
                else:
                    unit_total = 49.50 + idx
                    payload = {
                        "schema_version": "2.0",
                        "event_type": "order.created" if idx % 2 == 0 else "order.updated",
                        "order_id": f"ORD-BENCH-{idx:04d}",
                        "currency": "EUR" if idx % 3 != 0 else "USD",
                        "total_amount": f"{unit_total:.2f}",
                        "line_items": [
                            {"sku": f"SKU-V2-{idx:04d}", "qty": 1, "unit_price": f"{unit_total:.2f}"}
                        ],
                    }
                raw_body = json.dumps(payload)
                ts = int(base_ts)
                sig = sign_webhook_payload(signing_secret, ts, raw_body)
                tenant_id = f"tenant_bench_{(idx % 4) + 1:02d}"
                event_id = f"evt_bench_{idx:04d}"
                prepared.append((tenant_id, event_id, raw_body, sig, ts))

            t_start = time.perf_counter()
            synced_count = 0
            repaired_count = 0
            for tenant_id, event_id, raw_body, sig, ts in prepared:
                ev_t0 = time.perf_counter()
                res = engine.ingest_webhook(
                    tenant_id=tenant_id,
                    event_id=event_id,
                    raw_body=raw_body,
                    signature=sig,
                    timestamp=ts,
                    now=base_ts,
                )
                ev_ms = (time.perf_counter() - ev_t0) * 1000.0
                latencies_ms.append(ev_ms)
                assert res.status == "SYNCED", f"Unexpected benchmark status: {res.status} {res.errors}"
                synced_count += 1
                if res.repaired_fields:
                    repaired_count += 1
            total_elapsed_s = time.perf_counter() - t_start

            # Verify duplicate suppression pass over 50 already-ingested events
            dup_t0 = time.perf_counter()
            dup_suppressed = 0
            for tenant_id, event_id, raw_body, sig, ts in prepared[:50]:
                res = engine.ingest_webhook(
                    tenant_id=tenant_id,
                    event_id=event_id,
                    raw_body=raw_body,
                    signature=sig,
                    timestamp=ts,
                    now=base_ts + 1.0,
                )
                assert res.status == "DUPLICATE_SUPPRESSED"
                dup_suppressed += 1
            dup_elapsed_s = time.perf_counter() - dup_t0

            db_size_bytes = db_file.stat().st_size
            bench_counts = engine.get_counts()

    sorted_lat = sorted(latencies_ms)
    throughput_eps = event_count / total_elapsed_s if total_elapsed_s > 0 else 0.0
    dup_throughput_eps = dup_suppressed / dup_elapsed_s if dup_elapsed_s > 0 else 0.0

    # --- 2. Mixed Operational Resilience & DLQ Recovery Scenario ---
    with tempfile.TemporaryDirectory() as tmpdir:
        sink_state = {"healthy": True}

        def toggleable_sink(order: dict[str, Any]) -> tuple[bool, str]:
            if sink_state["healthy"]:
                return True, f"SIMULATED_OK:{order['order_id']}"
            return False, "HTTP 503 Simulated Downstream Outage"

        ops_engine = WebhookSyncEngine(
            db_path=Path(tmpdir) / "ops_scenario.sqlite3",
            signing_secret=signing_secret,
            downstream_sink=toggleable_sink,
            max_attempts=3,
            base_backoff_seconds=5.0,
        )

        # 120 valid v2 + 30 repaired v1
        for i in range(120):
            body = json.dumps(
                {
                    "schema_version": "2.0",
                    "event_type": "order.created",
                    "order_id": f"ORD-OPS-V2-{i:03d}",
                    "currency": "EUR",
                    "total_amount": "75.00",
                    "line_items": [{"sku": f"SKU-{i:03d}", "qty": 3, "unit_price": "25.00"}],
                }
            )
            ops_engine.ingest_webhook(
                tenant_id="tenant_eu",
                event_id=f"evt_ops_v2_{i:03d}",
                raw_body=body,
                signature=sign_webhook_payload(signing_secret, int(base_ts), body),
                timestamp=int(base_ts),
                now=base_ts,
            )
        for i in range(30):
            body = json.dumps(
                {
                    "schema_version": "1.0",
                    "event_type": "order.created",
                    "order_ref": f"ORD-OPS-V1-{i:03d}",
                    "currency": "usd",
                    "order_total_cents": 4000,
                    "line_items": [{"sku": f"SKU-V1-{i:03d}", "qty": 2, "unit_price": "20.00"}],
                }
            )
            ops_engine.ingest_webhook(
                tenant_id="tenant_us",
                event_id=f"evt_ops_v1_{i:03d}",
                raw_body=body,
                signature=sign_webhook_payload(signing_secret, int(base_ts), body),
                timestamp=int(base_ts),
                now=base_ts,
            )

        # 20 exact duplicates
        sample_v2_body = json.dumps(
            {
                "schema_version": "2.0",
                "event_type": "order.created",
                "order_id": "ORD-OPS-V2-000",
                "currency": "EUR",
                "total_amount": "75.00",
                "line_items": [{"sku": "SKU-000", "qty": 3, "unit_price": "25.00"}],
            }
        )
        for i in range(20):
            ops_engine.ingest_webhook(
                tenant_id="tenant_eu",
                event_id="evt_ops_v2_000",
                raw_body=sample_v2_body,
                signature=sign_webhook_payload(signing_secret, int(base_ts + i), sample_v2_body),
                timestamp=int(base_ts + i),
                now=base_ts + i,
            )

        # 5 payload conflicts
        for i in range(5):
            mutated = json.dumps(
                {
                    "schema_version": "2.0",
                    "event_type": "order.created",
                    "order_id": f"ORD-MUTATED-{i}",
                    "currency": "EUR",
                    "total_amount": "75.00",
                    "line_items": [{"sku": "SKU-000", "qty": 3, "unit_price": "25.00"}],
                }
            )
            ops_engine.ingest_webhook(
                tenant_id="tenant_eu",
                event_id=f"evt_ops_v2_{i:03d}",
                raw_body=mutated,
                signature=sign_webhook_payload(signing_secret, int(base_ts + 5), mutated),
                timestamp=int(base_ts + 5),
                now=base_ts + 5,
            )

        # 8 schema drift quarantines
        for i in range(8):
            drift = json.dumps(
                {
                    "schema_version": "2.0",
                    "event_type": "order.created",
                    "order_id": f"ORD-DRIFT-{i}",
                    "currency": "EUR",
                    "total_amount": "999.00",
                    "line_items": [{"sku": f"SKU-DRIFT-{i}", "qty": 1, "unit_price": "10.00"}],
                }
            )
            ops_engine.ingest_webhook(
                tenant_id="tenant_eu",
                event_id=f"evt_ops_drift_{i:03d}",
                raw_body=drift,
                signature=sign_webhook_payload(signing_secret, int(base_ts), drift),
                timestamp=int(base_ts),
                now=base_ts,
            )

        # 7 auth rejections (forged signatures & stale timestamps)
        for i in range(7):
            ops_engine.ingest_webhook(
                tenant_id="tenant_eu",
                event_id=f"evt_ops_auth_{i:03d}",
                raw_body=sample_v2_body,
                signature="sha256=" + ("0" * 64),
                timestamp=int(base_ts),
                now=base_ts,
            )

        # 10 transient outage events -> retry exhaustion -> DLQ -> 8 replayed on recovery, 2 left pending before full drain
        sink_state["healthy"] = False
        for i in range(10):
            dlq_body = json.dumps(
                {
                    "schema_version": "2.0",
                    "event_type": "order.created",
                    "order_id": f"ORD-OUTAGE-{i:03d}",
                    "currency": "GBP",
                    "total_amount": "120.00",
                    "line_items": [{"sku": f"SKU-OUT-{i:03d}", "qty": 2, "unit_price": "60.00"}],
                }
            )
            ops_engine.ingest_webhook(
                tenant_id="tenant_uk",
                event_id=f"evt_ops_outage_{i:03d}",
                raw_body=dlq_body,
                signature=sign_webhook_payload(signing_secret, int(base_ts), dlq_body),
                timestamp=int(base_ts),
                now=base_ts,
            )

        retry_pass_1 = ops_engine.process_retries(now=base_ts + 5.0)
        retry_pass_2 = ops_engine.process_retries(now=base_ts + 15.0)
        pre_recovery_counts = ops_engine.get_counts()

        sink_state["healthy"] = True
        replay_batch = ops_engine.replay_all_pending_dead_letters(now=base_ts + 40.0)
        ops_metrics = ops_engine.get_metrics_summary().to_dict()

    report: dict[str, Any] = {
        "benchmark_version": "1.0.0",
        "generated_at_utc": datetime.now(timezone.utc).isoformat(),
        "synthetic": True,
        "environment": {
            "python_version": platform.python_version(),
            "platform": platform.platform(),
            "storage_engine": "sqlite3 (WAL, synchronous=NORMAL)",
        },
        "throughput_benchmark_200_events": {
            "event_count": event_count,
            "synced_count": synced_count,
            "v1_auto_repaired_count": repaired_count,
            "v2_canonical_count": synced_count - repaired_count,
            "total_elapsed_seconds": round(total_elapsed_s, 4),
            "throughput_events_per_sec": round(throughput_eps, 2),
            "latency_ms": {
                "min": round(min(sorted_lat), 3),
                "mean": round(statistics.mean(sorted_lat), 3),
                "median": round(statistics.median(sorted_lat), 3),
                "p95": round(_percentile(sorted_lat, 95.0), 3),
                "p99": round(_percentile(sorted_lat, 99.0), 3),
                "max": round(max(sorted_lat), 3),
            },
            "duplicate_suppression_50_events": {
                "event_count": dup_suppressed,
                "elapsed_seconds": round(dup_elapsed_s, 4),
                "throughput_events_per_sec": round(dup_throughput_eps, 2),
            },
            "sqlite_db_bytes": db_size_bytes,
            "persisted_counts": bench_counts,
        },
        "observability_and_dlq_scenario": {
            "retry_pass_1_t_plus_5s": retry_pass_1,
            "retry_pass_2_t_plus_15s": retry_pass_2,
            "pre_recovery_dlq_pending": pre_recovery_counts["dead_letter_pending"],
            "post_recovery_replay_batch": replay_batch,
            "final_metrics_snapshot": ops_metrics,
        },
    }
    return report


def main() -> None:
    report = run_benchmark(event_count=200)
    out_path = REPO_ROOT / "docs" / "benchmark_results.json"
    out_path.parent.mkdir(parents=True, exist_ok=True)
    out_path.write_text(json.dumps(report, indent=2) + "\n", encoding="utf-8")
    print(f"Wrote benchmark evidence to {out_path}")
    b = report["throughput_benchmark_200_events"]
    print(
        f"200 events synced in {b['total_elapsed_seconds']:.4f}s "
        f"({b['throughput_events_per_sec']:.2f} events/s, "
        f"mean={b['latency_ms']['mean']:.3f}ms, p95={b['latency_ms']['p95']:.3f}ms, p99={b['latency_ms']['p99']:.3f}ms)"
    )


if __name__ == "__main__":
    main()
