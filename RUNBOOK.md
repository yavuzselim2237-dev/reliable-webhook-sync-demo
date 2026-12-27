# Operations & Incident Runbook — Reliable Webhook Sync

## 1. Routine Operations

### Health & Observability Checks
- Query `GET /v1/health` to verify SQLite WAL readiness and monitor `dead_letter_pending` and `schema_quarantine_total`.
- Query `GET /v1/metrics` to track ingestion volume, `AUTH_REJECTED` spikes, `PAYLOAD_CONFLICT` alerts, and p95 latency.
- Structured JSONL lifecycle logs are emitted via `JsonLogEmitter` without ever printing the HMAC signing secret.

### Scheduled Retry Processing
Run `engine.process_retries()` on a fixed worker cadence (e.g., every 1–5 seconds). Because `next_retry_at` is persisted in SQLite (`idx_events_retry_due`), premature worker ticks are safe no-ops and process restarts never lose scheduled retries.

### Verification Command
```bash
python -B -m unittest discover -s tests -v
```

---

## 2. Dead-Letter Queue (DLQ) Triage & Recovery

1. **Identify Cause**: Inspect `dead_letter_queue` entries (`engine.store.list_dead_letters(status="PENDING_REPLAY")`) and check `failure_reason` (e.g., downstream maintenance HTTP 503).
2. **Confirm Downstream Health**: Verify the downstream target has recovered before initiating replay.
3. **Replay Single Event**:
   - Python API: `engine.replay_dead_letter(tenant_id="...", event_id="...")`
   - HTTP API: `POST /v1/dlq/replay` with `{"tenant_id": "...", "event_id": "..."}`
4. **Batch Drain**: Execute `engine.replay_all_pending_dead_letters()` (optionally scoped by `tenant_id`).
5. **Audit Trail**: Inspect `replay_audit` (`engine.store.list_replay_audit()`) to verify every replay attempt (`SYNCED` or `FAILED`) with UTC timestamps. Re-replaying an already `REPLAYED` item is idempotent (`DUPLICATE_SUPPRESSED`).

---

## 3. Schema Quarantine Triage

1. Query `engine.store.list_quarantined()` to review `raw_payload` and `reasons`.
2. Distinguish between:
   - **Upstream bug / arithmetic corruption** (e.g., `total_amount` mismatch): Notify upstream sender to reissue a corrected event with a new `event_id`.
   - **Intentional upstream schema evolution**: Add an explicit deterministic mapping in `src/reliable_webhook_sync/schema.py`, add unit tests in `tests/test_schema_and_idempotency.py`, and re-run the test suite.

---

## 4. Incident & Rollback Procedures

### Signing Secret Rotation
1. Coordinate secret cutover with upstream webhook producers.
2. Monitor `AUTH_REJECTED` counts via `GET /v1/metrics`; a sudden spike indicates mismatched signing keys or clock drift exceeding `WEBHOOK_MAX_SKEW_SECONDS` (default `300s`).

### Payload Conflict (`PAYLOAD_CONFLICT`) Alert
A `409 PAYLOAD_CONFLICT` indicates a producer reused `(tenant_id, event_id)` with different payload bytes (possible upstream bug or tampering attempt). The original event record is preserved untouched; investigate the producer before taking corrective action.

### Local Demo Reset
Remove local `.sqlite3`, `.sqlite3-wal`, and `.sqlite3-shm` files inside `./data/` and re-run `python -B -m unittest discover -s tests -v`.
