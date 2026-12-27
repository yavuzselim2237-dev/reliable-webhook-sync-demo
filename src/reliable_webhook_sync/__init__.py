"""
Reliable Webhook Sync — Standalone Event Ingestion, Idempotency,
Schema-Drift Guard, Exponential Backoff Retry & Dead-Letter Queue Engine.

Pure Python 3.12 standard library implementation with isolated SQLite WAL storage.
"""
from __future__ import annotations

from .config import MAX_PAYLOAD_BYTES, SyncConfig
from .engine import RetryPolicy, WebhookSyncEngine, WebhookSyncResult
from .http_server import WebhookHTTPHandler, create_webhook_http_server
from .observability import JsonLogEmitter, MetricsSnapshot
from .schema import (
    SUPPORTED_SCHEMA_VERSIONS,
    VALID_CURRENCIES,
    VALID_EVENT_TYPES,
    normalize_and_validate_order_payload,
)
from .security import (
    compute_payload_sha256,
    sign_webhook_payload,
    validate_raw_payload_limits,
    verify_hmac_signature,
)
from .storage import SQLiteSyncStore

__all__ = [
    "MAX_PAYLOAD_BYTES",
    "SUPPORTED_SCHEMA_VERSIONS",
    "VALID_CURRENCIES",
    "VALID_EVENT_TYPES",
    "JsonLogEmitter",
    "MetricsSnapshot",
    "RetryPolicy",
    "SQLiteSyncStore",
    "SyncConfig",
    "WebhookHTTPHandler",
    "WebhookSyncEngine",
    "WebhookSyncResult",
    "compute_payload_sha256",
    "create_webhook_http_server",
    "normalize_and_validate_order_payload",
    "sign_webhook_payload",
    "validate_raw_payload_limits",
    "verify_hmac_signature",
]

__version__ = "1.0.0"
