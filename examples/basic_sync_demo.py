"""
Basic end-to-end demonstration of Reliable Webhook Sync:
  1. Valid v2 ingestion
  2. Legacy v1 auto-repair
  3. Exact duplicate suppression
  4. Mutated payload conflict detection
  5. Breaking schema drift quarantine
  6. Structured observability metrics summary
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
    dataset = json.loads((REPO_ROOT / "examples" / "sample_webhooks.json").read_text(encoding="utf-8"))
    signing_secret = "CHANGE_ME_LOCAL_HMAC_SECRET"
    now_ts = 1_735_000_000.0

    with tempfile.TemporaryDirectory() as tmpdir:
        engine = WebhookSyncEngine(
            db_path=Path(tmpdir) / "demo_sync.sqlite3",
            signing_secret=signing_secret,
        )

        print("=== 1. Ingesting Synthetic Dataset Cases ===")
        for case in dataset["cases"]:
            raw = json.dumps(case["payload"])
            ts = int(now_ts)
            sig = sign_webhook_payload(signing_secret, ts, raw)
            result = engine.ingest_webhook(
                tenant_id=case["tenant_id"],
                event_id=case["event_id"],
                raw_body=raw,
                signature=sig,
                timestamp=ts,
                now=now_ts,
            )
            print(
                f"  [{case['case_id']}] status={result.status} "
                f"repaired={result.repaired_fields} errors={result.errors}"
            )

        print("\n=== 2. Idempotency & Payload Conflict Check ===")
        first = dataset["cases"][0]
        raw_first = json.dumps(first["payload"])
        sig_first = sign_webhook_payload(signing_secret, int(now_ts + 2), raw_first)
        dup_res = engine.ingest_webhook(
            tenant_id=first["tenant_id"],
            event_id=first["event_id"],
            raw_body=raw_first,
            signature=sig_first,
            timestamp=int(now_ts + 2),
            now=now_ts + 2,
        )
        print(f"  Exact duplicate -> status={dup_res.status}")

        tampered_payload = dict(first["payload"])
        tampered_payload["order_id"] = "ORD-TAMPERED-999"
        raw_tampered = json.dumps(tampered_payload)
        sig_tampered = sign_webhook_payload(signing_secret, int(now_ts + 3), raw_tampered)
        conflict_res = engine.ingest_webhook(
            tenant_id=first["tenant_id"],
            event_id=first["event_id"],
            raw_body=raw_tampered,
            signature=sig_tampered,
            timestamp=int(now_ts + 3),
            now=now_ts + 3,
        )
        print(f"  Mutated same event_id -> status={conflict_res.status}")

        print("\n=== 3. Observability Metrics Summary ===")
        print(json.dumps(engine.get_metrics_summary().to_dict(), indent=2))


if __name__ == "__main__":
    main()
