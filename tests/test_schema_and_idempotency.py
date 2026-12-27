"""Schema validation, v1->v2 repair, Decimal reconciliation, quarantine, and idempotency tests."""
from __future__ import annotations

import json
from pathlib import Path
import sys
import tempfile
import unittest

REPO_ROOT = Path(__file__).resolve().parents[1]
if str(REPO_ROOT) not in sys.path:
    sys.path.insert(0, str(REPO_ROOT))

from src.reliable_webhook_sync import (
    WebhookSyncEngine,
    normalize_and_validate_order_payload,
    sign_webhook_payload,
)


class TestSchemaAndIdempotency(unittest.TestCase):
    def setUp(self) -> None:
        self.signing_secret = "CHANGE_ME_SCHEMA_TEST_SECRET"
        self.now = 1_735_000_100.0

    def _ingest(
        self,
        engine: WebhookSyncEngine,
        *,
        tenant_id: str = "tenant_alpha",
        event_id: str,
        raw_body: bytes | str,
        now_offset: float = 0.0,
    ):
        ts = int(self.now + now_offset)
        sig = sign_webhook_payload(self.signing_secret, ts, raw_body)
        return engine.ingest_webhook(
            tenant_id=tenant_id,
            event_id=event_id,
            raw_body=raw_body,
            signature=sig,
            timestamp=ts,
            now=self.now + now_offset,
        )

    def test_v1_legacy_payload_repaired_deterministically(self) -> None:
        v1_payload = {
            "schema_version": "1.0",
            "event_type": "order.created",
            "order_ref": "  ORD-V1-8801  ",
            "currency": "gbp",
            "order_total_cents": 19995,
            "line_items": [
                {"sku": "SKU-1", "qty": 1, "unit_price": "100.00"},
                {"sku": "SKU-2", "qty": 1, "unit_price": 99.95},
            ],
        }
        normalized, repaired, errors = normalize_and_validate_order_payload(v1_payload)
        self.assertEqual(errors, [])
        self.assertIsNotNone(normalized)
        assert normalized is not None
        self.assertEqual(normalized["schema_version"], "2.0")
        self.assertEqual(normalized["source_schema_version"], "1.0")
        self.assertEqual(normalized["order_id"], "ORD-V1-8801")
        self.assertEqual(normalized["currency"], "GBP")
        self.assertEqual(normalized["total_amount"], "199.95")
        self.assertIn("order_ref->order_id", repaired)
        self.assertIn("currency->UPPER", repaired)
        self.assertIn("order_total_cents->total_amount", repaired)

    def test_decimal_rounding_tolerance_boundary(self) -> None:
        # 0.01 difference tolerated for penny rounding; 0.02 rejected
        within_penny = {
            "schema_version": "2.0",
            "event_type": "order.updated",
            "order_id": "ORD-PENNY-OK",
            "currency": "USD",
            "total_amount": "10.01",
            "line_items": [{"sku": "SKU-P1", "qty": 1, "unit_price": "10.00"}],
        }
        norm_ok, _, errs_ok = normalize_and_validate_order_payload(within_penny)
        self.assertIsNotNone(norm_ok)
        self.assertEqual(errs_ok, [])

        exceeds_penny = dict(within_penny)
        exceeds_penny["total_amount"] = "10.02"
        norm_bad, _, errs_bad = normalize_and_validate_order_payload(exceeds_penny)
        self.assertIsNone(norm_bad)
        self.assertTrue(any("math drift" in e.lower() for e in errs_bad))

    def test_breaking_schema_drift_cases_quarantined(self) -> None:
        bad_payloads = [
            ("evt_bad_json", b"{not-valid-json"),
            ("evt_bad_utf8", b"\xff\xfe\xfd"),
            ("evt_array_root", json.dumps([1, 2, 3])),
            (
                "evt_bad_version",
                json.dumps(
                    {
                        "schema_version": "3.0",
                        "event_type": "order.created",
                        "order_id": "ORD-1",
                        "currency": "EUR",
                        "total_amount": "10.00",
                        "line_items": [{"sku": "S1", "qty": 1, "unit_price": "10.00"}],
                    }
                ),
            ),
            (
                "evt_bad_event_type",
                json.dumps(
                    {
                        "schema_version": "2.0",
                        "event_type": "invoice.paid",
                        "order_id": "ORD-2",
                        "currency": "EUR",
                        "total_amount": "10.00",
                        "line_items": [{"sku": "S1", "qty": 1, "unit_price": "10.00"}],
                    }
                ),
            ),
            (
                "evt_bad_currency",
                json.dumps(
                    {
                        "schema_version": "2.0",
                        "event_type": "order.created",
                        "order_id": "ORD-3",
                        "currency": "BTC",
                        "total_amount": "10.00",
                        "line_items": [{"sku": "S1", "qty": 1, "unit_price": "10.00"}],
                    }
                ),
            ),
            (
                "evt_zero_qty",
                json.dumps(
                    {
                        "schema_version": "2.0",
                        "event_type": "order.created",
                        "order_id": "ORD-4",
                        "currency": "EUR",
                        "total_amount": "0.00",
                        "line_items": [{"sku": "S1", "qty": 0, "unit_price": "10.00"}],
                    }
                ),
            ),
            (
                "evt_bool_cents",
                json.dumps(
                    {
                        "schema_version": "1.0",
                        "event_type": "order.created",
                        "order_ref": "ORD-5",
                        "currency": "EUR",
                        "order_total_cents": True,
                        "line_items": [{"sku": "S1", "qty": 1, "unit_price": "0.01"}],
                    }
                ),
            ),
            (
                "evt_empty_items",
                json.dumps(
                    {
                        "schema_version": "2.0",
                        "event_type": "order.created",
                        "order_id": "ORD-6",
                        "currency": "EUR",
                        "total_amount": "10.00",
                        "line_items": [],
                    }
                ),
            ),
        ]
        with tempfile.TemporaryDirectory() as tmpdir:
            engine = WebhookSyncEngine(db_path=Path(tmpdir) / "schema.sqlite3", signing_secret=self.signing_secret)
            for event_id, raw in bad_payloads:
                res = self._ingest(engine, event_id=event_id, raw_body=raw)
                self.assertEqual(res.status, "SCHEMA_QUARANTINED", f"Expected quarantine for {event_id}")
                self.assertTrue(len(res.errors) > 0)

            self.assertEqual(engine.get_counts()["schema_quarantine"], len(bad_payloads))
            quarantined = engine.store.list_quarantined(tenant_id="tenant_alpha")
            self.assertEqual(len(quarantined), len(bad_payloads))

    def test_idempotency_conflict_and_multi_tenant_isolation(self) -> None:
        payload = {
            "schema_version": "2.0",
            "event_type": "order.created",
            "order_id": "ORD-IDEM-01",
            "currency": "EUR",
            "total_amount": "120.00",
            "line_items": [{"sku": "SKU-IDEM", "qty": 2, "unit_price": "60.00"}],
        }
        raw = json.dumps(payload)

        with tempfile.TemporaryDirectory() as tmpdir:
            engine = WebhookSyncEngine(db_path=Path(tmpdir) / "idem.sqlite3", signing_secret=self.signing_secret)

            r1 = self._ingest(engine, tenant_id="tenant_a", event_id="evt_shared_01", raw_body=raw)
            self.assertEqual(r1.status, "SYNCED")

            # Identical event_id & body on same tenant -> suppressed
            r2 = self._ingest(engine, tenant_id="tenant_a", event_id="evt_shared_01", raw_body=raw, now_offset=2.0)
            self.assertEqual(r2.status, "DUPLICATE_SUPPRESSED")

            # Identical event_id with mutated payload on same tenant -> PAYLOAD_CONFLICT
            mutated = dict(payload)
            mutated["order_id"] = "ORD-IDEM-TAMPERED"
            r3 = self._ingest(
                engine,
                tenant_id="tenant_a",
                event_id="evt_shared_01",
                raw_body=json.dumps(mutated),
                now_offset=3.0,
            )
            self.assertEqual(r3.status, "PAYLOAD_CONFLICT")

            # Identical event_id on a DIFFERENT tenant -> must sync independently
            r4 = self._ingest(engine, tenant_id="tenant_b", event_id="evt_shared_01", raw_body=raw, now_offset=4.0)
            self.assertEqual(r4.status, "SYNCED")
            self.assertEqual(engine.get_counts()["events"], 2)


if __name__ == "__main__":
    unittest.main(verbosity=2)
