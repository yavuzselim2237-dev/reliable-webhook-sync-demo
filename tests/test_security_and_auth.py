"""Security, HMAC signature, replay window, size cap, NUL-byte, and SQLi resistance tests."""
from __future__ import annotations

import json
import math
from pathlib import Path
import sys
import tempfile
import unittest

REPO_ROOT = Path(__file__).resolve().parents[1]
if str(REPO_ROOT) not in sys.path:
    sys.path.insert(0, str(REPO_ROOT))

from src.reliable_webhook_sync import (
    MAX_PAYLOAD_BYTES,
    WebhookSyncEngine,
    sign_webhook_payload,
)


def _valid_order(order_id: str = "ORD-SEC-01") -> dict:
    return {
        "schema_version": "2.0",
        "event_type": "order.created",
        "order_id": order_id,
        "currency": "EUR",
        "total_amount": "50.00",
        "line_items": [{"sku": "SKU-SEC-1", "qty": 2, "unit_price": "25.00"}],
    }


class TestSecurityAndAuth(unittest.TestCase):
    def setUp(self) -> None:
        self.signing_secret = "CHANGE_ME_TEST_HMAC_SIGNING_SECRET"
        self.now = 1_735_000_000.0

    def test_valid_hmac_signature_passes(self) -> None:
        with tempfile.TemporaryDirectory() as tmpdir:
            engine = WebhookSyncEngine(db_path=Path(tmpdir) / "sec.sqlite3", signing_secret=self.signing_secret)
            raw = json.dumps(_valid_order())
            sig = sign_webhook_payload(self.signing_secret, int(self.now), raw)
            res = engine.ingest_webhook(
                tenant_id="tenant_sec",
                event_id="evt_valid_hmac",
                raw_body=raw,
                signature=sig,
                timestamp=int(self.now),
                now=self.now,
            )
            self.assertEqual(res.status, "SYNCED")
            self.assertIsNotNone(res.payload_sha256)

    def test_forged_and_tampered_signatures_rejected(self) -> None:
        with tempfile.TemporaryDirectory() as tmpdir:
            engine = WebhookSyncEngine(db_path=Path(tmpdir) / "sec.sqlite3", signing_secret=self.signing_secret)
            raw = json.dumps(_valid_order())
            forged = engine.ingest_webhook(
                tenant_id="tenant_sec",
                event_id="evt_forged",
                raw_body=raw,
                signature="sha256=" + ("0" * 64),
                timestamp=int(self.now),
                now=self.now,
            )
            self.assertEqual(forged.status, "AUTH_REJECTED")

            valid_sig = sign_webhook_payload(self.signing_secret, int(self.now), raw)
            tampered_body = raw.replace("50.00", "51.00")
            tampered = engine.ingest_webhook(
                tenant_id="tenant_sec",
                event_id="evt_tampered",
                raw_body=tampered_body,
                signature=valid_sig,
                timestamp=int(self.now),
                now=self.now,
            )
            self.assertEqual(tampered.status, "AUTH_REJECTED")

            missing_sig = engine.ingest_webhook(
                tenant_id="tenant_sec",
                event_id="evt_missing_sig",
                raw_body=raw,
                signature="",
                timestamp=int(self.now),
                now=self.now,
            )
            self.assertEqual(missing_sig.status, "AUTH_REJECTED")
            self.assertEqual(engine.get_counts()["events"], 0)

    def test_replay_window_boundaries(self) -> None:
        with tempfile.TemporaryDirectory() as tmpdir:
            engine = WebhookSyncEngine(
                db_path=Path(tmpdir) / "sec.sqlite3",
                signing_secret=self.signing_secret,
                max_skew_seconds=300,
            )
            raw = json.dumps(_valid_order())

            # Exact -300s and +300s boundaries should pass
            for idx, offset in enumerate((-300, 300)):
                ts = int(self.now) + offset
                sig = sign_webhook_payload(self.signing_secret, ts, raw)
                res = engine.ingest_webhook(
                    tenant_id="tenant_sec",
                    event_id=f"evt_boundary_ok_{idx}",
                    raw_body=raw,
                    signature=sig,
                    timestamp=ts,
                    now=self.now,
                )
                self.assertEqual(res.status, "SYNCED")

            # -301s stale and +301s future should fail closed
            for idx, offset in enumerate((-301, 301)):
                ts = int(self.now) + offset
                sig = sign_webhook_payload(self.signing_secret, ts, raw)
                res = engine.ingest_webhook(
                    tenant_id="tenant_sec",
                    event_id=f"evt_boundary_fail_{idx}",
                    raw_body=raw,
                    signature=sig,
                    timestamp=ts,
                    now=self.now,
                )
                self.assertEqual(res.status, "AUTH_REJECTED")

    def test_non_finite_and_invalid_timestamps_rejected(self) -> None:
        with tempfile.TemporaryDirectory() as tmpdir:
            engine = WebhookSyncEngine(db_path=Path(tmpdir) / "sec.sqlite3", signing_secret=self.signing_secret)
            raw = json.dumps(_valid_order())
            for idx, bad_ts in enumerate((math.nan, math.inf, -math.inf, True, "not-a-timestamp", None)):
                res = engine.ingest_webhook(
                    tenant_id="tenant_sec",
                    event_id=f"evt_bad_ts_{idx}",
                    raw_body=raw,
                    signature="sha256=" + ("a" * 64),
                    timestamp=bad_ts,
                    now=self.now,
                )
                self.assertEqual(res.status, "AUTH_REJECTED")

            with self.assertRaises(ValueError):
                sign_webhook_payload(self.signing_secret, math.nan, raw)
            with self.assertRaises(ValueError):
                sign_webhook_payload(self.signing_secret, True, raw)  # type: ignore[arg-type]

    def test_payload_size_cap_empty_and_nul_byte_guardrails(self) -> None:
        with tempfile.TemporaryDirectory() as tmpdir:
            engine = WebhookSyncEngine(db_path=Path(tmpdir) / "sec.sqlite3", signing_secret=self.signing_secret)

            empty = engine.ingest_webhook(
                tenant_id="tenant_sec",
                event_id="evt_empty",
                raw_body=b"",
                signature="sha256=0",
                timestamp=int(self.now),
                now=self.now,
            )
            self.assertEqual(empty.status, "REJECTED_INVALID")

            nul = engine.ingest_webhook(
                tenant_id="tenant_sec",
                event_id="evt_nul",
                raw_body=b'{"order_id":"ORD-\x00-1"}',
                signature="sha256=0",
                timestamp=int(self.now),
                now=self.now,
            )
            self.assertEqual(nul.status, "REJECTED_INVALID")

            oversized = b"x" * (MAX_PAYLOAD_BYTES + 1)
            big = engine.ingest_webhook(
                tenant_id="tenant_sec",
                event_id="evt_big",
                raw_body=oversized,
                signature="sha256=0",
                timestamp=int(self.now),
                now=self.now,
            )
            self.assertEqual(big.status, "REJECTED_INVALID")

            missing_ids = engine.ingest_webhook(
                tenant_id="",
                event_id="evt_no_tenant",
                raw_body=b"{}",
                signature="sha256=0",
                timestamp=int(self.now),
                now=self.now,
            )
            self.assertEqual(missing_ids.status, "REJECTED_INVALID")

    def test_sql_injection_payloads_safely_parameterized(self) -> None:
        with tempfile.TemporaryDirectory() as tmpdir:
            engine = WebhookSyncEngine(db_path=Path(tmpdir) / "sec.sqlite3", signing_secret=self.signing_secret)
            sqli_payload = {
                "schema_version": "2.0",
                "event_type": "order.created",
                "order_id": "ORD-1'; DROP TABLE events;--",
                "currency": "EUR",
                "total_amount": "10.00",
                "line_items": [{"sku": "SKU-1'); DELETE FROM dead_letter_queue;--", "qty": 1, "unit_price": "10.00"}],
            }
            raw = json.dumps(sqli_payload)
            sig = sign_webhook_payload(self.signing_secret, int(self.now), raw)
            res = engine.ingest_webhook(
                tenant_id="tenant'; DROP TABLE events;--",
                event_id="evt_sqli'; DROP TABLE schema_quarantine;--",
                raw_body=raw,
                signature=sig,
                timestamp=int(self.now),
                now=self.now,
            )
            self.assertEqual(res.status, "SYNCED")
            self.assertEqual(engine.get_counts()["events"], 1)
            stored = engine.store.get_event(
                "tenant'; DROP TABLE events;--",
                "evt_sqli'; DROP TABLE schema_quarantine;--",
            )
            self.assertIsNotNone(stored)
            assert stored is not None
            self.assertEqual(stored["normalized_order"]["order_id"], "ORD-1'; DROP TABLE events;--")

    def test_structured_logs_never_expose_signing_secret(self) -> None:
        with tempfile.TemporaryDirectory() as tmpdir:
            engine = WebhookSyncEngine(db_path=Path(tmpdir) / "sec.sqlite3", signing_secret=self.signing_secret)
            raw = json.dumps(_valid_order())
            sig = sign_webhook_payload(self.signing_secret, int(self.now), raw)
            engine.ingest_webhook(
                tenant_id="tenant_sec",
                event_id="evt_log_check_1",
                raw_body=raw,
                signature=sig,
                timestamp=int(self.now),
                now=self.now,
            )
            engine.ingest_webhook(
                tenant_id="tenant_sec",
                event_id="evt_log_check_2",
                raw_body=raw,
                signature="sha256=" + ("f" * 64),
                timestamp=int(self.now),
                now=self.now,
            )
            serialized_logs = json.dumps(engine.logger.records)
            self.assertNotIn(self.signing_secret, serialized_logs)


if __name__ == "__main__":
    unittest.main(verbosity=2)
