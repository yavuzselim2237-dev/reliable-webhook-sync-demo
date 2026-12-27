# Reliable Webhook Sync

> Production-grade standalone webhook ingestion, cryptographic verification, SHA-256 idempotency, v1/v2 `Decimal` schema-drift repair & quarantine, exponential backoff retry, Dead-Letter Queue (DLQ) replay, and structured JSON observability engine built purely with the Python 3.12 standard library and isolated SQLite WAL storage.

**License:** Released under the [MIT License](LICENSE) (`Copyright (c) 2026 Yavuz Selim`).

---

## 1. Project Overview

**Reliable Webhook Sync** is a self-contained reference implementation demonstrating how to build a fault-tolerant, security-hardened commerce order webhook ingestion and synchronization gateway without heavy runtime dependencies.

It ingests signed order webhooks over Python API or HTTP (`POST /v1/webhooks/orders`), enforces constant-time HMAC-SHA256 authentication and replay-window protection (`±300s`), deduplicates deliveries via tenant-scoped SHA-256 digests, repairs benign `v1 -> v2` schema evolution while quarantining breaking arithmetic or schema drift, persists state durably in SQLite WAL tables, and recovers from downstream outages using exponential backoff retries and an audited Dead-Letter Queue (DLQ).

*Scope disclaimer: This standalone repository uses 100% synthetic order payloads and an injectable simulated downstream sink (`DownstreamSink`). It does not claim or bundle live storefront (e.g., third-party e-commerce SaaS) or production ERP connections.*

---

## 2. Business Problem

Order synchronization pipelines between e-commerce storefronts and downstream fulfillment, accounting, or ERP systems routinely fail in predictable, costly ways:

- **Duplicate deliveries** during network timeouts create duplicate invoices, double shipments, or inventory over-allocations.
- **Silent payload mutation** on reused event IDs can overwrite financial records without raising an alert.
- **Upstream schema drift** (e.g., legacy cent-integer fields vs. decimal string totals, lowercase currencies, or broken line-item arithmetic) corrupts downstream ledgers or crashes batch workers.
- **Transient downstream outages** (maintenance windows, HTTP 503 bursts) cause permanent event loss when ingestion endpoints lack durable retry queues and replayable dead-letter storage.
- **Weak webhook verification** exposes ingestion endpoints to forged order injection, replay attacks, oversized payload DoS, and SQL injection.

---

## 3. Technical Challenge

Designing a reliable webhook boundary requires coordinating multiple orthogonal guarantees atomically:

1. **Fail-closed edge security**: Enforce size caps (`<= 256 KiB`), reject NUL bytes, validate timestamps (`abs(now - ts) <= 300s`, rejecting `NaN`/`Inf`/`bool`), and perform constant-time HMAC-SHA256 verification before parsing untrusted JSON.
2. **Distinguishing benign retries from conflicts**: An idempotency key `(tenant_id, event_id)` alone is insufficient—exact duplicates must return `200 DUPLICATE_SUPPRESSED`, whereas a reused ID with a differing SHA-256 payload digest must fail loudly with `409 PAYLOAD_CONFLICT`.
3. **Deterministic financial normalization**: Floating-point arithmetic introduces rounding drift; order totals and line items must be reconciled using `decimal.Decimal` (`ROUND_HALF_UP`) while supporting explicit, auditable `v1 -> v2` repairs and fail-closed quarantine for breaking drift.
4. **Zero-loss retry & idempotent replay**: Transient downstream failures must back off exponentially (`base * 2^(attempt-1)` capped at `max_backoff`), transition cleanly to `DEAD_LETTERED` after `max_attempts`, survive process restarts, and support idempotent operator replay with an immutable audit log.

---

## 4. Solution Architecture

The package (`src/reliable_webhook_sync/`) separates responsibilities into focused, single-purpose modules:

- **`config.py` (`SyncConfig`)**: Validated runtime settings and environment loader (`from_env()`).
- **`security.py`**: Raw payload guardrails (`<= 256 KiB`, non-empty, zero NUL bytes), SHA-256 hashing, canonical `<int(ts)>.<raw_body>` signing, replay window checks, and constant-time `hmac.compare_digest()` verification.
- **`schema.py`**: Canonical `v2.0` schema validator, deterministic `Decimal` line-item arithmetic reconciler (`tolerance <= 0.01`), and benign `v1 -> v2` auto-repair (`order_ref -> order_id`, `order_total_cents -> total_amount`, lowercase currency normalization).
- **`storage.py` (`SQLiteSyncStore`)**: Isolated SQLite WAL persistence across 4 parameterized tables (`events`, `dead_letter_queue`, `schema_quarantine`, `replay_audit`) supporting both safe per-operation connections and high-throughput thread-local session reuse via context manager (`with engine:`).
- **`engine.py` (`WebhookSyncEngine`, `RetryPolicy`)**: Core state machine orchestrating ingestion, deduplication, schema quarantine, backoff scheduling (`process_retries`), single and batch DLQ replay (`replay_dead_letter`, `replay_all_pending_dead_letters`), and telemetry aggregation.
- **`observability.py` (`JsonLogEmitter`, `MetricsSnapshot`)**: Secret-safe structured JSONL event logging and real-time latency/status metrics aggregation.
- **`http_server.py` (`WebhookHTTPHandler`)**: Zero-dependency stdlib `ThreadingHTTPServer` exposing `/v1/webhooks/orders`, `/v1/dlq/replay`, `/v1/metrics`, and `/v1/health` (documented in [`docs/api_contract.md`](docs/api_contract.md)).

---

## 5. Technology Stack

| Layer | Technology | Rationale |
| --- | --- | --- |
| **Language** | Python 3.12 (Standard Library only) | Zero runtime supply-chain dependencies; portable and auditable |
| **Persistence** | `sqlite3` (WAL mode, `synchronous=NORMAL`, `foreign_keys=ON`) | ACID durability, crash-safe local state, zero external DB setup |
| **Cryptography** | `hmac`, `hashlib` (`HMAC-SHA256`, `SHA-256`) | Constant-time signature verification and exact body fingerprinting |
| **Financial Math** | `decimal.Decimal` (`ROUND_HALF_UP`) | Exact two-decimal-place order and line-item arithmetic |
| **HTTP Transport** | `http.server.ThreadingHTTPServer` | Built-in JSON REST interface for webhooks, DLQ replay, health, metrics |
| **Testing & CI** | `unittest`, GitHub Actions (`.github/workflows/ci.yml`) | Reproducible zero-install test execution across environments |
| **Diagram Tooling (Dev Optional)** | Pillow (`PIL`) | Generates crisp architecture and observability PNG artifacts |

---

## 6. Key Features

- **Constant-Time HMAC-SHA256 & 300s Replay Protection**: Canonical `<timestamp>.<raw_body>` verification using `hmac.compare_digest()`, rejecting forged signatures, body tampering, stale/future timestamps, and non-finite inputs.
- **Tenant-Scoped SHA-256 Idempotency & Conflict Detection**: Enforces `(tenant_id, event_id)` uniqueness—exact retries return `DUPLICATE_SUPPRESSED`, while mutated payloads on a reused ID return `409 PAYLOAD_CONFLICT`.
- **v1/v2 Schema Repair & Fail-Closed Quarantine**: Repairs legacy `order_ref`, `order_total_cents`, and lowercase currencies into canonical `v2.0` `Decimal` orders while isolating invalid JSON, unsupported currencies, negative quantities, or math drift into `schema_quarantine`.
- **Exponential Backoff Retries & Dead-Letter Queue (DLQ)**: Schedules transient downstream failures with capped exponential backoff (`5s -> 10s -> DEAD_LETTERED` at `max_attempts=3`) and supports single or batch DLQ replay with immutable `replay_audit` tracking and idempotent re-replay suppression.
- **Structured JSON Observability & HTTP Endpoints**: Emits secret-free JSONL lifecycle logs and exposes `GET /v1/metrics` and `GET /v1/health` alongside `POST /v1/webhooks/orders` and `POST /v1/dlq/replay`.

---

## 7. Architecture Diagram

### Ingestion, Security & Recovery Pipeline
![Reliable Webhook Sync Architecture Diagram](architecture/architecture_diagram.png)

```mermaid
flowchart LR
    A["Webhook Producer"] --> B["Edge Guard (<=256 KiB, No NUL)"]
    B --> C["HMAC-SHA256 + 300s Replay Window"]
    C -->|Invalid| C1["401 AUTH_REJECTED"]
    C -->|Valid| D["SHA-256 Idempotency Lookup"]
    D -->|Same Digest| D1["200 DUPLICATE_SUPPRESSED"]
    D -->|Different Digest| D2["409 PAYLOAD_CONFLICT"]
    D -->|New Event| E["v1/v2 Schema & Decimal Guard"]
    E -->|Drift / Bad JSON| E1["422 SCHEMA_QUARANTINED"]
    E -->|Valid v2.0| F["Injectable Downstream Sink"]
    F -->|ACK| F1["200 SYNCED"]
    F -->|Transient Err| G["202 RETRY_SCHEDULED (Backoff)"]
    G -->|Attempts >= Max| H["503 DEAD_LETTERED (DLQ)"]
    H -->|Operator Replay| I["replay_audit -> SYNCED"]
```

### Exponential Backoff Retry & DLQ State Machine
![DLQ Recovery State Machine](architecture/dlq_recovery_flow.png)

```mermaid
stateDiagram-v2
    [*] --> INGESTED
    INGESTED --> SYNCED: Downstream ACK
    INGESTED --> RETRY_SCHEDULED: Transient Error (attempt < max)
    RETRY_SCHEDULED --> SYNCED: Retry ACK
    RETRY_SCHEDULED --> RETRY_SCHEDULED: Retry Error (attempt < max, 2x backoff)
    RETRY_SCHEDULED --> DEAD_LETTERED: Attempt Exhausted (attempt >= max)
    DEAD_LETTERED --> DEAD_LETTERED: Failed Replay (audit=FAILED)
    DEAD_LETTERED --> REPLAYED: Successful Replay (audit=SYNCED)
    REPLAYED --> REPLAYED: Duplicate Replay Suppressed
```

---

## 8. Installation

Requires **Python 3.12+** (no third-party runtime packages needed).

```bash
git clone <repository-url>
cd reliable-webhook-sync-demo

# Optional: inspect requirements.txt (stdlib runtime; Pillow only if regenerating PNGs)
python --version
```

---

## 9. Configuration

Copy `.env.example` to `.env` for local development (never commit real secrets). All variables are loaded by `SyncConfig.from_env()`:

| Environment Variable | Default | Description |
| --- | --- | --- |
| `WEBHOOK_DB_PATH` | `./data/webhook_sync.sqlite3` | Path to isolated SQLite WAL database |
| `WEBHOOK_SIGNING_SECRET` | `CHANGE_ME_LOCAL_HMAC_SECRET` | Shared HMAC-SHA256 signing secret (dummy default only) |
| `WEBHOOK_MAX_SKEW_SECONDS` | `300` | Maximum allowed clock skew / replay window in seconds |
| `WEBHOOK_MAX_ATTEMPTS` | `3` | Total delivery attempts before transitioning to `dead_letter_queue` |
| `WEBHOOK_BASE_BACKOFF_SECONDS` | `5.0` | Initial retry delay (`base * 2^(attempt-1)`) |
| `WEBHOOK_MAX_BACKOFF_SECONDS` | `300.0` | Upper bound cap for exponential backoff |
| `WEBHOOK_MAX_PAYLOAD_BYTES` | `262144` | Hard maximum request body size (`256 KiB`) |
| `WEBHOOK_HTTP_HOST` | `127.0.0.1` | Bind host for the stdlib HTTP server adapter |
| `WEBHOOK_HTTP_PORT` | `8080` | Bind port for the stdlib HTTP server adapter |

---

## 10. Example Usage

### Run Built-In Demonstrations
```bash
# 1. Ingestion, v1 repair, deduplication, conflict detection, quarantine & metrics
python -B examples/basic_sync_demo.py

# 2. Simulated downstream outage, exponential backoff, DLQ exhaustion & audited replay
python -B examples/dlq_recovery_demo.py

# 3. Reproducible 200-synthetic-event benchmark & observability JSON evidence
python -B examples/benchmark_runner.py
```

### Python Library Quickstart
```python
import json
import time
from src.reliable_webhook_sync import WebhookSyncEngine, sign_webhook_payload

signing_secret = "CHANGE_ME_LOCAL_HMAC_SECRET"
payload = {
    "schema_version": "1.0",
    "event_type": "order.created",
    "order_ref": "ORD-2026-9002",
    "currency": "eur",
    "order_total_cents": 15000,
    "line_items": [{"sku": "SKU-C300", "qty": 3, "unit_price": "50.00"}],
}
raw_body = json.dumps(payload)
ts = int(time.time())
signature = sign_webhook_payload(signing_secret, ts, raw_body)

with WebhookSyncEngine(db_path="./data/demo.sqlite3", signing_secret=signing_secret) as engine:
    result = engine.ingest_webhook(
        tenant_id="tenant_northwind_eu",
        event_id="evt_demo_1002",
        raw_body=raw_body,
        signature=signature,
        timestamp=ts,
    )
    print(result.status, result.repaired_fields, result.normalized_order["total_amount"])
```

Full HTTP endpoint specifications and headers are documented in [`docs/api_contract.md`](docs/api_contract.md).

---

## 11. Sample Data

Synthetic test fixtures live in [`examples/sample_webhooks.json`](examples/sample_webhooks.json) (`synthetic: true`), covering five deterministic scenarios:

- **`SYNC-V2-01`**: Canonical v2.0 `order.created` payload in `EUR` (`249.50` across 2 line items).
- **`REPAIR-V1-02`**: Legacy v1.0 payload (`order_ref`, `currency: "eur"`, `order_total_cents: 15000`) auto-repaired to canonical v2.0 (`150.00 EUR`).
- **`SYNC-V2-03`**: Canonical v2.0 `order.updated` payload in `USD` (`89.97`).
- **`DRIFT-MATH-04`**: Breaking arithmetic drift (`total_amount: "999.00"` vs. line-item sum `45.00`) routed to `schema_quarantine`.
- **`DRIFT-CURRENCY-05`**: Unsupported currency (`JPY`) routed to `schema_quarantine`.

---

## 12. Testing

The test suite under `tests/` covers unit, integration, negative, boundary, security, and throughput regression cases with zero external dependencies:

```bash
python -B -m unittest discover -s tests -v
```

| Test Module | Coverage |
| --- | --- |
| [`tests/test_security_and_auth.py`](tests/test_security_and_auth.py) | Valid/forged/tampered HMAC-SHA256, `±300s` replay boundary (`-301s`/`+301s` rejected), `NaN`/`Inf`/`bool` timestamps, empty/NUL/`>256 KiB` payloads, SQLi parameterization, secret-free logs |
| [`tests/test_schema_and_idempotency.py`](tests/test_schema_and_idempotency.py) | Legacy v1 auto-repair, `Decimal` `0.01` rounding boundary, 9 breaking schema/JSON/UTF-8 quarantine cases, `DUPLICATE_SUPPRESSED` vs `PAYLOAD_CONFLICT`, multi-tenant isolation |
| [`tests/test_retry_dlq_and_observability.py`](tests/test_retry_dlq_and_observability.py) | Backoff policy & cap, retry recovery, attempt exhaustion -> DLQ, failed replay audit, persistence across SQLite restarts, idempotent re-replay, batch DLQ drain, JSONL logs, metrics & health |
| [`tests/test_http_integration_and_config.py`](tests/test_http_integration_and_config.py) | `SyncConfig` validation & `from_env()`, live local `ThreadingHTTPServer` integration (`200`, `400`, `401`, `409`, `422`, `503`, `404`), 200-event throughput regression |

Latest verified run: **18 tests passed (`OK`)** in `1.241s`.

---

## 13. Benchmark Results

All numbers below are measured directly by running `python -B examples/benchmark_runner.py` on **Python 3.12.10** (`Windows-11-10.0.26200-SP0`, `sqlite3` WAL `synchronous=NORMAL`). Raw JSON evidence is persisted in [`docs/benchmark_results.json`](docs/benchmark_results.json).

### 200-Synthetic-Event Signed Ingestion Benchmark (Persistent WAL Session)

| Metric | Measured Value |
| --- | --- |
| **Events Ingested & Committed** | `200` (`160` v2 canonical + `40` v1 auto-repaired) |
| **Total Elapsed Time** | `0.0170 s` |
| **Sustained Throughput** | `11,777.38 events/sec` |
| **Latency — Min / Median / Mean** | `0.042 ms` / `0.050 ms` / `0.085 ms` |
| **Latency — P95 / P99 / Max** | `0.093 ms` / `0.141 ms` / `5.579 ms` |
| **50-Event Duplicate Suppression Pass** | `0.0009 s` (`55,011.55 events/sec`) |
| **SQLite Database Footprint (200 events)** | `36,864 bytes` |

### Mixed 200-Request Observability & DLQ Recovery Scenario (Per-Call Connection Mode)

| Outcome / Metric | Measured Count / Value |
| --- | --- |
| **Immediate `SYNCED`** | `150` (`120` v2 + `30` v1 auto-repaired) |
| **`DUPLICATE_SUPPRESSED`** | `20` |
| **`PAYLOAD_CONFLICT`** | `5` |
| **`SCHEMA_QUARANTINED`** | `8` |
| **`AUTH_REJECTED`** | `7` |
| **`RETRY_SCHEDULED` -> `DEAD_LETTERED` -> `REPLAYED`** | `10` scheduled -> `10` DLQ at `t+15s` -> `10/10` (`100%`) replayed on recovery |
| **Final DLQ Pending / Replay Audit Success** | `0` pending / `10` `SYNCED` (`0` failed) |
| **Per-Call Connection Avg / P95 Latency** | `5.147 ms` / `8.118 ms` |

![Measured Observability & DLQ Recovery Snapshot](docs/screenshots/sync_observability_snapshot.png)

---

## 14. Security Considerations

See [`SECURITY.md`](SECURITY.md) for the complete control matrix. Key properties enforced in code and verified in tests:

- **Constant-Time Verification**: `hmac.compare_digest()` prevents timing attacks on HMAC verification.
- **Replay Window Enforcement**: Requests older or newer than `max_skew_seconds` (`300s`) fail closed before database writes.
- **Input & Resource Guardrails**: Empty payloads, payloads exceeding `262,144` bytes (`256 KiB`), and embedded NUL bytes (`0x00`) are rejected before JSON decoding.
- **Zero SQL Injection Surface**: Every SQLite query uses `?` parameter binding; SQLi strings in `tenant_id`, `event_id`, `order_id`, or `sku` are stored safely as literal values.
- **Secret-Safe Logs**: `JsonLogEmitter` never records `signing_secret` or raw signature headers.

---

## 15. Known Limitations

- **Single-Node SQLite Persistence**: SQLite WAL provides strong single-host durability and high local throughput, but horizontal multi-writer scaling requires swapping `SQLiteSyncStore` for a shared transactional store (e.g., PostgreSQL).
- **Simulated Downstream Sink**: Downstream delivery is abstracted behind an injectable `DownstreamSink` callback rather than real external storefront or ERP API clients.
- **In-Process Metrics Memory Window**: Runtime latency percentiles in `WebhookSyncEngine` track a rolling in-memory window of up to `5,000` recent requests (persistent event/DLQ/quarantine/audit counts remain durable in SQLite).
- **HTTP Transport Scope**: The built-in `ThreadingHTTPServer` adapter is suited for local testing, demos, and low-to-moderate traffic; production internet-facing deployments should sit behind TLS termination and a reverse proxy.

---

## 16. Future Improvements

- **PostgreSQL Storage Adapter**: Implement the same store interface over PostgreSQL with `SELECT ... FOR UPDATE SKIP LOCKED` for multi-worker horizontal retry processing.
- **Dual-Secret Zero-Downtime Rotation**: Accept a `[current_secret, previous_secret]` list during scheduled HMAC key rollovers.
- **Backoff Jitter & Circuit Breaker**: Add bounded random jitter to exponential backoff and an adaptive circuit breaker when downstream failure rates exceed a threshold.
- **Prometheus / OpenTelemetry Export**: Expose native Prometheus text exposition format alongside `GET /v1/metrics` and propagate W3C `traceparent` correlation IDs.
- **Quarantine Inspection & Patch Workflow**: Add an authenticated operator endpoint to inspect `schema_quarantine` records and re-ingest corrected payloads under a tracked audit ID.

---

## License

Released under the [MIT License](LICENSE) (`Copyright (c) 2026 Yavuz Selim`).
