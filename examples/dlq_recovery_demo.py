"""
Exponential Backoff Retry, Dead-Letter Queue (DLQ), and Operator Replay Demonstration.

Simulates a transient downstream ERP outage, verifies deterministic backoff scheduling
(5s -> 10s -> DEAD_LETTERED at max_attempts=3), then simulates recovery and audited replay.
"""
from __future__ import annotations

import json
from pathlib import Path
import sys
import tempfile

REPO_ROOT = Path(__file__).resolve().parents[1]
if str(REPO_ROOT) not in sys.path:
    sys.path.insert(0, str(REPO_ROOT))

from src.reliable_webhook_sync import WebhookSyncEngine, sign_webhook_payload


def main() -> None:
    downstream_state = {"available": False}

    def simulated_downstream_sink(order: dict) -> tuple[bool, str]:
        if downstream_state["available"]:
            return True, f"SIMULATED_ERP_SYNCED:{order['order_id']}"
        return False, "HTTP 503 Simulated Downstream Maintenance Window"

    signing_secret = "CHANGE_ME_LOCAL_HMAC_SECRET"
    t0 = 1_735_000_000.0
    payload = {
        "schema_version": "2.0",
        "event_type": "order.created",
        "order_id": "ORD-DLQ-5001",
        "currency": "EUR",
        "total_amount": "199.90",
        "line_items": [{"sku": "SKU-DLQ-1", "qty": 2, "unit_price": "99.95"}],
    }
    raw = json.dumps(payload)
    sig = sign_webhook_payload(signing_secret, int(t0), raw)

    with tempfile.TemporaryDirectory() as tmpdir:
        engine = WebhookSyncEngine(
            db_path=Path(tmpdir) / "dlq_demo.sqlite3",
            signing_secret=signing_secret,
            downstream_sink=simulated_downstream_sink,
            max_attempts=3,
            base_backoff_seconds=5.0,
            max_backoff_seconds=300.0,
        )

        r1 = engine.ingest_webhook(
            tenant_id="tenant_northwind_eu",
            event_id="evt_dlq_5001",
            raw_body=raw,
            signature=sig,
            timestamp=int(t0),
            now=t0,
        )
        print(f"Attempt 1 (t+0s): status={r1.status}, next_retry_in={r1.next_retry_at - t0:.1f}s")

        c2 = engine.process_retries(now=t0 + 5.0)
        print(f"Attempt 2 (t+5s): retry_counts={c2}")

        c3 = engine.process_retries(now=t0 + 15.0)
        print(f"Attempt 3 (t+15s): retry_counts={c3}")
        print(f"DLQ pending count: {engine.get_counts()['dead_letter_pending']}")

        # Downstream recovers -> operator triggers DLQ replay
        downstream_state["available"] = True
        replay_res = engine.replay_dead_letter(
            tenant_id="tenant_northwind_eu",
            event_id="evt_dlq_5001",
            now=t0 + 30.0,
        )
        print(f"DLQ Replay (t+30s): status={replay_res.status}, attempts={replay_res.attempts}")
        print("Final counts:", json.dumps(engine.get_counts(), indent=2))
        print("Replay audit:", json.dumps(engine.store.list_replay_audit(), indent=2))


if __name__ == "__main__":
    main()
