"""HTTP adapter integration, SyncConfig validation, and 200-event throughput regression tests."""
from __future__ import annotations

import http.client
import json
from pathlib import Path
import sys
import tempfile
import threading
import time
import unittest

REPO_ROOT = Path(__file__).resolve().parents[1]
if str(REPO_ROOT) not in sys.path:
    sys.path.insert(0, str(REPO_ROOT))

from src.reliable_webhook_sync import (
    MAX_PAYLOAD_BYTES,
    SyncConfig,
    WebhookSyncEngine,
    create_webhook_http_server,
    sign_webhook_payload,
)


class TestConfigAndHTTPIntegration(unittest.TestCase):
    def setUp(self) -> None:
        self.signing_secret = "CHANGE_ME_HTTP_TEST_SECRET"

    def test_sync_config_from_env_and_validation(self) -> None:
        cfg = SyncConfig.from_env(
            {
                "WEBHOOK_DB_PATH": "./tmp_test/sync.sqlite3",
                "WEBHOOK_SIGNING_SECRET": "CHANGE_ME_CUSTOM_ENV_SECRET",
                "WEBHOOK_MAX_SKEW_SECONDS": "120",
                "WEBHOOK_MAX_ATTEMPTS": "4",
                "WEBHOOK_BASE_BACKOFF_SECONDS": "2.5",
                "WEBHOOK_MAX_BACKOFF_SECONDS": "60.0",
                "WEBHOOK_HTTP_HOST": "127.0.0.1",
                "WEBHOOK_HTTP_PORT": "9090",
            }
        )
        self.assertEqual(cfg.max_skew_seconds, 120)
        self.assertEqual(cfg.max_attempts, 4)
        self.assertEqual(cfg.http_port, 9090)

        with self.assertRaises(ValueError):
            SyncConfig(db_path=Path("x.db"), signing_secret="")
        with self.assertRaises(ValueError):
            SyncConfig(db_path=Path("x.db"), signing_secret="abc", max_attempts=0)
        with self.assertRaises(ValueError):
            SyncConfig(db_path=Path("x.db"), signing_secret="abc", base_backoff_seconds=10.0, max_backoff_seconds=5.0)
        with self.assertRaises(ValueError):
            SyncConfig(db_path=Path("x.db"), signing_secret="abc", max_payload_bytes=MAX_PAYLOAD_BYTES + 1)

    def test_http_endpoints_end_to_end(self) -> None:
        sink_state = {"healthy": True}

        def sink(order: dict) -> tuple[bool, str]:
            if sink_state["healthy"]:
                return True, f"SYNCED:{order['order_id']}"
            return False, "HTTP 503 Downstream Maintenance"

        with tempfile.TemporaryDirectory() as tmpdir:
            engine = WebhookSyncEngine(
                db_path=Path(tmpdir) / "http_test.sqlite3",
                signing_secret=self.signing_secret,
                downstream_sink=sink,
                max_attempts=1,
            )
            server = create_webhook_http_server(engine, host="127.0.0.1", port=0)
            port = server.server_address[1]
            thread = threading.Thread(target=server.serve_forever, daemon=True)
            thread.start()
            try:
                def request(method: str, path: str, body: bytes = b"", headers: dict | None = None):
                    conn = http.client.HTTPConnection("127.0.0.1", port, timeout=5)
                    hdrs = dict(headers or {})
                    if method == "POST":
                        hdrs.setdefault("Content-Length", str(len(body)))
                        hdrs.setdefault("Content-Type", "application/json")
                    conn.request(method, path, body=body if method == "POST" else None, headers=hdrs)
                    resp = conn.getresponse()
                    data = json.loads(resp.read().decode("utf-8"))
                    status = resp.status
                    conn.close()
                    return status, data

                # 1. Health endpoint
                code, health = request("GET", "/v1/health")
                self.assertEqual(code, 200)
                self.assertEqual(health["status"], "ok")

                # 2. Valid signed webhook
                now_ts = int(time.time())
                order_body = json.dumps(
                    {
                        "schema_version": "2.0",
                        "event_type": "order.created",
                        "order_id": "ORD-HTTP-01",
                        "currency": "EUR",
                        "total_amount": "60.00",
                        "line_items": [{"sku": "SKU-HTTP", "qty": 2, "unit_price": "30.00"}],
                    }
                ).encode("utf-8")
                sig = sign_webhook_payload(self.signing_secret, now_ts, order_body)
                code, body = request(
                    "POST",
                    "/v1/webhooks/orders",
                    body=order_body,
                    headers={
                        "X-Tenant-Id": "tenant_http",
                        "X-Event-Id": "evt_http_01",
                        "X-Webhook-Timestamp": str(now_ts),
                        "X-Webhook-Signature": sig,
                    },
                )
                self.assertEqual(code, 200)
                self.assertEqual(body["status"], "SYNCED")

                # 3. Duplicate -> 200 DUPLICATE_SUPPRESSED
                code, dup = request(
                    "POST",
                    "/v1/webhooks/orders",
                    body=order_body,
                    headers={
                        "X-Tenant-Id": "tenant_http",
                        "X-Event-Id": "evt_http_01",
                        "X-Webhook-Timestamp": str(now_ts),
                        "X-Webhook-Signature": sig,
                    },
                )
                self.assertEqual(code, 200)
                self.assertEqual(dup["status"], "DUPLICATE_SUPPRESSED")

                # 4. Payload conflict -> 409 PAYLOAD_CONFLICT
                mutated = order_body.replace(b"ORD-HTTP-01", b"ORD-HTTP-99")
                mutated_sig = sign_webhook_payload(self.signing_secret, now_ts, mutated)
                code, conflict = request(
                    "POST",
                    "/v1/webhooks/orders",
                    body=mutated,
                    headers={
                        "X-Tenant-Id": "tenant_http",
                        "X-Event-Id": "evt_http_01",
                        "X-Webhook-Timestamp": str(now_ts),
                        "X-Webhook-Signature": mutated_sig,
                    },
                )
                self.assertEqual(code, 409)
                self.assertEqual(conflict["status"], "PAYLOAD_CONFLICT")

                # 5. Forged HMAC -> 401 AUTH_REJECTED
                code, unauth = request(
                    "POST",
                    "/v1/webhooks/orders",
                    body=order_body,
                    headers={
                        "X-Tenant-Id": "tenant_http",
                        "X-Event-Id": "evt_http_badauth",
                        "X-Webhook-Timestamp": str(now_ts),
                        "X-Webhook-Signature": "sha256=" + ("0" * 64),
                    },
                )
                self.assertEqual(code, 401)
                self.assertEqual(unauth["status"], "AUTH_REJECTED")

                # 6. Schema drift -> 422 SCHEMA_QUARANTINED
                drift_body = json.dumps(
                    {
                        "schema_version": "2.0",
                        "event_type": "order.created",
                        "order_id": "ORD-HTTP-DRIFT",
                        "currency": "EUR",
                        "total_amount": "999.00",
                        "line_items": [{"sku": "SKU-X", "qty": 1, "unit_price": "10.00"}],
                    }
                ).encode("utf-8")
                drift_sig = sign_webhook_payload(self.signing_secret, now_ts, drift_body)
                code, drift = request(
                    "POST",
                    "/v1/webhooks/orders",
                    body=drift_body,
                    headers={
                        "X-Tenant-Id": "tenant_http",
                        "X-Event-Id": "evt_http_drift",
                        "X-Webhook-Timestamp": str(now_ts),
                        "X-Webhook-Signature": drift_sig,
                    },
                )
                self.assertEqual(code, 422)
                self.assertEqual(drift["status"], "SCHEMA_QUARANTINED")

                # 7. Downstream outage -> 503 DEAD_LETTERED, then /v1/dlq/replay -> 200 SYNCED
                sink_state["healthy"] = False
                code, dlq_res = request(
                    "POST",
                    "/v1/webhooks/orders",
                    body=order_body,
                    headers={
                        "X-Tenant-Id": "tenant_http",
                        "X-Event-Id": "evt_http_dlq",
                        "X-Webhook-Timestamp": str(now_ts),
                        "X-Webhook-Signature": sig,
                    },
                )
                self.assertEqual(code, 503)
                self.assertEqual(dlq_res["status"], "DEAD_LETTERED")

                sink_state["healthy"] = True
                replay_payload = json.dumps({"tenant_id": "tenant_http", "event_id": "evt_http_dlq"}).encode("utf-8")
                code, replay_res = request("POST", "/v1/dlq/replay", body=replay_payload)
                self.assertEqual(code, 200)
                self.assertEqual(replay_res["status"], "SYNCED")

                # 8. Metrics endpoint
                code, metrics = request("GET", "/v1/metrics")
                self.assertEqual(code, 200)
                self.assertEqual(metrics["persisted_events_total"], 3)
                self.assertEqual(metrics["dead_letter_pending"], 0)
                self.assertEqual(metrics["dead_letter_replayed"], 1)
                self.assertEqual(metrics["schema_quarantine_total"], 1)

                # 9. Unknown route -> 404
                code, _ = request("GET", "/v1/does-not-exist")
                self.assertEqual(code, 404)
            finally:
                server.shutdown()
                server.server_close()

    def test_200_event_throughput_regression(self) -> None:
        with tempfile.TemporaryDirectory() as tmpdir:
            with WebhookSyncEngine(
                db_path=Path(tmpdir) / "perf_200.sqlite3",
                signing_secret=self.signing_secret,
            ) as engine:
                now_ts = 1_735_000_500.0
                payload = {
                    "schema_version": "2.0",
                    "event_type": "order.created",
                    "order_id": "ORD-PERF-01",
                    "currency": "EUR",
                    "total_amount": "125.00",
                    "line_items": [{"sku": "SKU-PERF", "qty": 5, "unit_price": "25.00"}],
                }
                raw = json.dumps(payload)
                sig = sign_webhook_payload(self.signing_secret, int(now_ts), raw)
                start = time.perf_counter()
                for idx in range(200):
                    res = engine.ingest_webhook(
                        tenant_id="tenant_perf",
                        event_id=f"evt_perf_{idx:04d}",
                        raw_body=raw,
                        signature=sig,
                        timestamp=int(now_ts),
                        now=now_ts,
                    )
                    self.assertEqual(res.status, "SYNCED")
                elapsed = time.perf_counter() - start
                self.assertEqual(engine.get_counts()["events"], 200)
                self.assertLess(elapsed, 2.0, f"200 SQLite webhook ingests took {elapsed:.3f}s")


if __name__ == "__main__":
    unittest.main(verbosity=2)
