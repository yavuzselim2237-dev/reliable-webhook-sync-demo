"""Exponential backoff retry, Dead-Letter Queue (DLQ), replay audit, and observability tests."""
from __future__ import annotations

import io
import json
from pathlib import Path
import sys
import tempfile
import unittest

REPO_ROOT = Path(__file__).resolve().parents[1]
if str(REPO_ROOT) not in sys.path:
    sys.path.insert(0, str(REPO_ROOT))

from src.reliable_webhook_sync import (
    JsonLogEmitter,
    RetryPolicy,
    WebhookSyncEngine,
    sign_webhook_payload,
)


class TestRetryDLQAndObservability(unittest.TestCase):
    def setUp(self) -> None:
        self.signing_secret = "CHANGE_ME_DLQ_TEST_SECRET"
        self.t0 = 1_735_000_200.0
        self.sample_payload = {
            "schema_version": "2.0",
            "event_type": "order.created",
            "order_id": "ORD-DLQ-100",
            "currency": "EUR",
            "total_amount": "80.00",
            "line_items": [{"sku": "SKU-DLQ", "qty": 4, "unit_price": "20.00"}],
        }

    def test_retry_policy_exponential_backoff_and_cap(self) -> None:
        policy = RetryPolicy(max_attempts=5, base_backoff_seconds=5.0, max_backoff_seconds=30.0)
        self.assertEqual(policy.compute_backoff_seconds(1), 5.0)
        self.assertEqual(policy.compute_backoff_seconds(2), 10.0)
        self.assertEqual(policy.compute_backoff_seconds(3), 20.0)
        self.assertEqual(policy.compute_backoff_seconds(4), 30.0)
        self.assertEqual(policy.compute_backoff_seconds(5), 30.0)

    def test_backoff_exhaustion_dlq_failed_replay_then_successful_replay(self) -> None:
        sink_state = {"healthy": False}

        def sink(_order: dict) -> tuple[bool, str]:
            if sink_state["healthy"]:
                return True, "DOWNSTREAM_SYNCED_OK"
            return False, "HTTP 503 Downstream Unavailable"

        log_buffer = io.StringIO()
        emitter = JsonLogEmitter(stream=log_buffer)

        with tempfile.TemporaryDirectory() as tmpdir:
            db_path = Path(tmpdir) / "dlq.sqlite3"
            engine = WebhookSyncEngine(
                db_path=db_path,
                signing_secret=self.signing_secret,
                downstream_sink=sink,
                max_attempts=3,
                base_backoff_seconds=5.0,
                max_backoff_seconds=60.0,
                logger=emitter,
            )
            raw = json.dumps(self.sample_payload)
            sig = sign_webhook_payload(self.signing_secret, int(self.t0), raw)

            # Attempt 1 -> RETRY_SCHEDULED (+5s)
            r1 = engine.ingest_webhook(
                tenant_id="tenant_dlq",
                event_id="evt_dlq_01",
                raw_body=raw,
                signature=sig,
                timestamp=int(self.t0),
                now=self.t0,
            )
            self.assertEqual(r1.status, "RETRY_SCHEDULED")
            self.assertEqual(r1.next_retry_at, self.t0 + 5.0)

            # Before backoff expires -> no work executed
            self.assertEqual(
                engine.process_retries(now=self.t0 + 4.9),
                {"synced": 0, "rescheduled": 0, "dead_lettered": 0},
            )

            # Attempt 2 at t0+5s -> rescheduled (+10s -> t0+15s)
            c2 = engine.process_retries(now=self.t0 + 5.0)
            self.assertEqual(c2, {"synced": 0, "rescheduled": 1, "dead_lettered": 0})

            # Attempt 3 at t0+15s -> DEAD_LETTERED
            c3 = engine.process_retries(now=self.t0 + 15.0)
            self.assertEqual(c3, {"synced": 0, "rescheduled": 0, "dead_lettered": 1})
            self.assertEqual(engine.get_counts()["dead_letter_pending"], 1)

            # Replay while still unhealthy -> remains DEAD_LETTERED and records FAILED audit
            failed_replay = engine.replay_dead_letter(
                tenant_id="tenant_dlq",
                event_id="evt_dlq_01",
                now=self.t0 + 20.0,
            )
            self.assertEqual(failed_replay.status, "DEAD_LETTERED")
            self.assertEqual(engine.get_counts()["dead_letter_pending"], 1)
            self.assertEqual(engine.get_counts()["replay_failed"], 1)

            # Downstream recovers -> restart engine from same SQLite DB to test persistence across restarts
            sink_state["healthy"] = True
            restarted_engine = WebhookSyncEngine(
                db_path=db_path,
                signing_secret=self.signing_secret,
                downstream_sink=sink,
                logger=emitter,
            )
            ok_replay = restarted_engine.replay_dead_letter(
                tenant_id="tenant_dlq",
                event_id="evt_dlq_01",
                now=self.t0 + 30.0,
            )
            self.assertEqual(ok_replay.status, "SYNCED")
            self.assertEqual(restarted_engine.get_counts()["dead_letter_pending"], 0)
            self.assertEqual(restarted_engine.get_counts()["dead_letter_replayed"], 1)
            self.assertEqual(restarted_engine.get_counts()["replay_success"], 1)

            # Replaying an already replayed DLQ item is idempotent
            dup_replay = restarted_engine.replay_dead_letter(
                tenant_id="tenant_dlq",
                event_id="evt_dlq_01",
                now=self.t0 + 35.0,
            )
            self.assertEqual(dup_replay.status, "DUPLICATE_SUPPRESSED")

            # Missing DLQ entry returns REJECTED_INVALID
            missing = restarted_engine.replay_dead_letter(
                tenant_id="tenant_dlq",
                event_id="evt_nonexistent",
                now=self.t0 + 36.0,
            )
            self.assertEqual(missing.status, "REJECTED_INVALID")

            # Verify structured JSON lines written to log stream
            lines = [json.loads(line) for line in log_buffer.getvalue().strip().splitlines()]
            self.assertGreaterEqual(len(lines), 5)
            self.assertTrue(all(line["component"] == "reliable-webhook-sync" for line in lines))

            # Verify metrics & health snapshots
            metrics = restarted_engine.get_metrics_summary().to_dict()
            self.assertEqual(metrics["persisted_events_total"], 1)
            self.assertEqual(metrics["dead_letter_pending"], 0)
            self.assertEqual(metrics["dead_letter_replayed"], 1)
            self.assertEqual(metrics["replay_audit_total"], 2)
            health = restarted_engine.get_health_status()
            self.assertEqual(health["status"], "ok")

    def test_max_attempts_one_immediate_dlq_and_batch_replay(self) -> None:
        sink_state = {"healthy": False}

        def sink(_order: dict) -> tuple[bool, str]:
            return (True, "OK") if sink_state["healthy"] else (False, "HTTP 502 Bad Gateway")

        with tempfile.TemporaryDirectory() as tmpdir:
            engine = WebhookSyncEngine(
                db_path=Path(tmpdir) / "immediate_dlq.sqlite3",
                signing_secret=self.signing_secret,
                downstream_sink=sink,
                max_attempts=1,
            )
            raw = json.dumps(self.sample_payload)
            sig = sign_webhook_payload(self.signing_secret, int(self.t0), raw)
            for idx in range(3):
                res = engine.ingest_webhook(
                    tenant_id="tenant_batch",
                    event_id=f"evt_imm_{idx}",
                    raw_body=raw,
                    signature=sig,
                    timestamp=int(self.t0),
                    now=self.t0,
                )
                self.assertEqual(res.status, "DEAD_LETTERED")

            self.assertEqual(engine.get_counts()["dead_letter_pending"], 3)
            sink_state["healthy"] = True
            batch = engine.replay_all_pending_dead_letters(tenant_id="tenant_batch", now=self.t0 + 10.0)
            self.assertEqual(batch, {"attempted": 3, "synced": 3, "failed": 0})
            self.assertEqual(engine.get_counts()["dead_letter_pending"], 0)
            self.assertEqual(engine.get_counts()["dead_letter_replayed"], 3)

    def test_retry_recovery_before_dlq(self) -> None:
        calls = {"n": 0}

        def flaky_sink(_order: dict) -> tuple[bool, str]:
            calls["n"] += 1
            if calls["n"] == 1:
                return False, "Temporary network timeout"
            return True, "Recovered on retry 2"

        with tempfile.TemporaryDirectory() as tmpdir:
            engine = WebhookSyncEngine(
                db_path=Path(tmpdir) / "recover.sqlite3",
                signing_secret=self.signing_secret,
                downstream_sink=flaky_sink,
                max_attempts=3,
                base_backoff_seconds=5.0,
            )
            raw = json.dumps(self.sample_payload)
            sig = sign_webhook_payload(self.signing_secret, int(self.t0), raw)
            r1 = engine.ingest_webhook(
                tenant_id="tenant_flaky",
                event_id="evt_flaky_1",
                raw_body=raw,
                signature=sig,
                timestamp=int(self.t0),
                now=self.t0,
            )
            self.assertEqual(r1.status, "RETRY_SCHEDULED")
            c2 = engine.process_retries(now=self.t0 + 5.0)
            self.assertEqual(c2, {"synced": 1, "rescheduled": 0, "dead_lettered": 0})
            self.assertEqual(engine.get_counts()["dead_letter_pending"], 0)


if __name__ == "__main__":
    unittest.main(verbosity=2)
