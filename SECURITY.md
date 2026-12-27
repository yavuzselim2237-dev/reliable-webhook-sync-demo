# Security Policy — Reliable Webhook Sync

## 1. Security Architecture & Controls

| Control | Implementation | Threat Mitigated |
| --- | --- | --- |
| **Constant-Time HMAC-SHA256** | `hmac.compare_digest()` over `<int(ts)>.<raw_body>` | Forged webhooks, payload tampering, timing side-channels |
| **Replay Window Protection** | Enforces `abs(now - timestamp) <= max_skew_seconds` (default `300s`); rejects `NaN`, `Inf`, `bool`, and non-numeric timestamps | Captured webhook replay attacks & parser edge cases |
| **Payload Size & Byte Caps** | Rejects empty bodies, bodies `> 262,144` bytes (`256 KiB`), and embedded NUL (`0x00`) bytes before parsing | Memory exhaustion DoS & C-string truncation bugs |
| **SHA-256 Idempotency & Conflict Detection** | Stores exact body digest per `(tenant_id, event_id)`; differing digest triggers `409 PAYLOAD_CONFLICT` | Duplicate order double-processing & silent event mutation |
| **Fail-Closed Schema Quarantine** | Strict `Decimal` arithmetic (`ROUND_HALF_UP`), currency allowlist, finite bounds; invalid payloads quarantined in `schema_quarantine` | Float precision drift, negative quantities, downstream data corruption |
| **SQL Injection Resistance** | 100% parameterized SQLite queries (`?` placeholders); zero SQL string interpolation | SQL injection via `tenant_id`, `event_id`, `order_id`, or `sku` |
| **Secret-Safe Observability** | `JsonLogEmitter` never logs `signing_secret` or raw signature credentials | Accidental credential leakage in log aggregation |
| **Zero Runtime Third-Party Dependencies** | Pure Python 3.12 standard library | Supply-chain dependency vulnerabilities |

---

## 2. Secret Handling Guidelines
- Never commit `.env` files or real HMAC signing secrets into version control.
- `.env.example` contains placeholder values (`CHANGE_ME_LOCAL_HMAC_SECRET`) for local demonstrations only.
- Rotate signing secrets periodically and inject them via environment variables or a dedicated secret manager in production deployments.

---

## 3. Scope Disclaimer
This repository is a standalone engineering demonstration using synthetic order payloads and an injectable simulated downstream sink. It does not bundle live storefront credentials, production ERP connectors, or external API keys.

---

## 4. Reporting a Vulnerability
If you discover a security vulnerability in this repository, please open a private security advisory or report it directly to the repository maintainer with reproduction steps before public disclosure.
