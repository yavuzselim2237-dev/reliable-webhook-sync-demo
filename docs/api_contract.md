# API Contract Specification — Reliable Webhook Sync

## 1. Scope & Transport
This document specifies the HTTP and JSON contract exposed by `src/reliable_webhook_sync/http_server.py` and backed by `WebhookSyncEngine`. All examples use synthetic order payloads and an injectable simulated downstream sink (no live external storefront or ERP connections).

- **Base URL (local default)**: `http://127.0.0.1:8080`
- **Content-Type**: `application/json; charset=utf-8`
- **Maximum Request Body**: `262,144` bytes (`256 KiB`)
- **Prohibited Bytes**: Embedded NUL bytes (`0x00`) are rejected before authentication.

---

## 2. Cryptographic Authentication Contract
Every `POST /v1/webhooks/orders` request MUST carry four headers:

| Header | Required | Description |
| --- | --- | --- |
| `X-Tenant-Id` | Yes | Tenant identifier scoping idempotency (`1..128` chars) |
| `X-Event-Id` | Yes | Upstream idempotency event identifier |
| `X-Webhook-Timestamp` | Yes | Unix epoch seconds (integer/numeric, within `±300s` of server clock) |
| `X-Webhook-Signature` | Yes | Canonical HMAC-SHA256 signature (`sha256=<64-hex-chars>`) |

### Canonical Signing Formula
```text
signed_material = "<int(timestamp)>." + raw_request_body_utf8_bytes
expected_header = "sha256=" + hex(HMAC_SHA256(signing_secret_utf8, signed_material))
```
Verification uses constant-time `hmac.compare_digest()`. Requests failing timestamp skew (`|now - timestamp| > 300s`), non-finite timestamps, missing headers, or invalid digests fail closed with `401 AUTH_REJECTED`.

---

## 3. Endpoints

### 3.1 `POST /v1/webhooks/orders`
Ingests, authenticates, deduplicates, validates/repairs, and dispatches a commerce order webhook.

#### Supported Request Payloads
- **Canonical v2.0**:
```json
{
  "schema_version": "2.0",
  "event_type": "order.created",
  "order_id": "ORD-2026-9001",
  "currency": "EUR",
  "total_amount": "249.50",
  "line_items": [
    {"sku": "SKU-A100", "qty": 2, "unit_price": "100.00"},
    {"sku": "SKU-B200", "qty": 1, "unit_price": "49.50"}
  ]
}
```
- **Legacy v1.0 (Benign Auto-Repair to v2.0)**:
```json
{
  "schema_version": "1.0",
  "event_type": "order.created",
  "order_ref": "ORD-2026-9002",
  "currency": "eur",
  "order_total_cents": 15000,
  "line_items": [
    {"sku": "SKU-C300", "qty": 3, "unit_price": "50.00"}
  ]
}
```
Supported `event_type` values: `order.created`, `order.updated`, `order.cancelled`.  
Supported `currency` values: `EUR`, `USD`, `GBP`.  
Arithmetic invariant: `|Decimal(total_amount) - sum(qty * Decimal(unit_price))| <= 0.01`.

#### HTTP Status Mapping

| HTTP Status | Engine `status` | Meaning |
| --- | --- | --- |
| `200 OK` | `SYNCED` | Authenticated, normalized, persisted, and acknowledged by downstream sink |
| `200 OK` | `DUPLICATE_SUPPRESSED` | Exact `(tenant_id, event_id)` + identical SHA-256 already ingested |
| `202 Accepted` | `RETRY_SCHEDULED` | Downstream sink returned transient error; scheduled with exponential backoff |
| `400 Bad Request` | `REJECTED_INVALID` | Missing tenant/event ID, empty body, NUL byte, or payload `> 256 KiB` |
| `401 Unauthorized` | `AUTH_REJECTED` | Forged HMAC signature, tampered body, or timestamp outside replay window |
| `409 Conflict` | `PAYLOAD_CONFLICT` | Reused `(tenant_id, event_id)` with a DIFFERENT SHA-256 payload digest |
| `422 Unprocessable Entity` | `SCHEMA_QUARANTINED` | Malformed JSON or breaking schema/currency/math drift quarantined in SQLite |
| `503 Service Unavailable` | `DEAD_LETTERED` | Attempt cap exhausted immediately (`max_attempts=1`); stored in `dead_letter_queue` |

#### Response Envelope Example (`200 OK`)
```json
{
  "attempts": 1,
  "errors": [],
  "event_id": "evt_demo_1002",
  "next_retry_at": null,
  "normalized_order": {
    "currency": "EUR",
    "event_type": "order.created",
    "line_items": [
      {"line_total": "150.00", "qty": 3, "sku": "SKU-C300", "unit_price": "50.00"}
    ],
    "order_id": "ORD-2026-9002",
    "repaired_fields": [
      "order_ref->order_id",
      "currency->UPPER",
      "order_total_cents->total_amount"
    ],
    "schema_version": "2.0",
    "source_schema_version": "1.0",
    "total_amount": "150.00"
  },
  "payload_sha256": "<64-char-sha256>",
  "repaired_fields": [
    "order_ref->order_id",
    "currency->UPPER",
    "order_total_cents->total_amount"
  ],
  "status": "SYNCED",
  "tenant_id": "tenant_northwind_eu"
}
```

---

### 3.2 `POST /v1/dlq/replay`
Triggers an audited replay of a specific Dead Letter Queue entry.

#### Request Body
```json
{
  "tenant_id": "tenant_northwind_eu",
  "event_id": "evt_dlq_5001"
}
```
#### Responses
- `200 OK` (`SYNCED`): Replay succeeded; DLQ marked `REPLAYED`, `events` updated to `SYNCED`, `replay_audit` appended.
- `200 OK` (`DUPLICATE_SUPPRESSED`): Entry was already `REPLAYED`; prevents double-delivery.
- `400 Bad Request` (`REJECTED_INVALID`): Entry does not exist in `dead_letter_queue`.
- `503 Service Unavailable` (`DEAD_LETTERED`): Downstream still failing; DLQ stays `PENDING_REPLAY` and `replay_audit` records `FAILED`.

---

### 3.3 `GET /v1/metrics`
Returns real-time JSON observability counters and latency percentiles (`avg_ingest_latency_ms`, `p95_ingest_latency_ms`, `status_counts`, `dead_letter_pending`, `dead_letter_replayed`, `schema_quarantine_total`, `replay_audit_total`).

---

### 3.4 `GET /v1/health`
Returns liveness and storage engine status (`status: "ok"`, `storage_engine: "sqlite-wal"`, pending DLQ & quarantine depths).
