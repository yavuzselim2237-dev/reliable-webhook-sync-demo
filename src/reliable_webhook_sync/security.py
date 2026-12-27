"""Cryptographic signature verification, replay protection, and payload guardrails."""
from __future__ import annotations

import hashlib
import hmac
import math
from typing import Any

from .config import MAX_PAYLOAD_BYTES


def compute_payload_sha256(raw_body: bytes | str) -> str:
    """Return lowercase hexadecimal SHA-256 digest of the exact raw webhook bytes."""
    body_bytes = raw_body.encode("utf-8") if isinstance(raw_body, str) else raw_body
    return hashlib.sha256(body_bytes).hexdigest()


def sign_webhook_payload(signing_secret: str, timestamp: int | float, raw_body: bytes | str) -> str:
    """
    Generate canonical HMAC-SHA256 webhook signature over `<int(timestamp)>.<raw_body>`.

    Returns a header-ready string formatted as `sha256=<64-char-hex>`.
    """
    if not signing_secret or not isinstance(signing_secret, str):
        raise ValueError("signing_secret must be a non-empty string")
    if isinstance(timestamp, bool) or not isinstance(timestamp, (int, float)):
        raise ValueError("timestamp must be a finite int or float")
    ts_float = float(timestamp)
    if not math.isfinite(ts_float):
        raise ValueError("timestamp must be finite")
    body_bytes = raw_body.encode("utf-8") if isinstance(raw_body, str) else raw_body
    signed_material = f"{int(ts_float)}.".encode("utf-8") + body_bytes
    digest = hmac.new(signing_secret.encode("utf-8"), signed_material, hashlib.sha256).hexdigest()
    return f"sha256={digest}"


def validate_raw_payload_limits(
    raw_body: bytes,
    *,
    max_payload_bytes: int = MAX_PAYLOAD_BYTES,
) -> str | None:
    """Enforce hard payload size limits and reject embedded NUL bytes."""
    if len(raw_body) == 0:
        return "Empty webhook payload body"
    if len(raw_body) > max_payload_bytes:
        return f"Payload exceeds {max_payload_bytes} byte limit"
    if b"\x00" in raw_body:
        return "NUL byte prohibited in webhook body"
    return None


def verify_hmac_signature(
    *,
    signing_secret: str,
    raw_body: bytes,
    signature: Any,
    timestamp: Any,
    now_ts: float,
    max_skew_seconds: int = 300,
) -> str | None:
    """
    Validate webhook authenticity and replay window using constant-time comparison.

    Returns `None` when valid, or an error description string on rejection.
    """
    if not signature or not isinstance(signature, str):
        return "Missing HMAC signature"
    if isinstance(timestamp, bool) or not isinstance(timestamp, (int, float, str)):
        return "Invalid non-numeric webhook timestamp"
    try:
        ts_float = float(timestamp)
    except (TypeError, ValueError):
        return "Invalid webhook timestamp"
    if not math.isfinite(ts_float) or not math.isfinite(now_ts):
        return "Non-finite webhook timestamp rejected"
    if abs(now_ts - ts_float) > max_skew_seconds:
        return f"Timestamp skew exceeds {max_skew_seconds}s replay window"
    expected = sign_webhook_payload(signing_secret, int(ts_float), raw_body)
    if not hmac.compare_digest(expected, signature.strip()):
        return "Invalid HMAC-SHA256 webhook signature"
    return None
