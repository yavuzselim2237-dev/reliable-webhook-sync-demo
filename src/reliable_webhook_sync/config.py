"""Configuration model and environment loader for Reliable Webhook Sync."""
from __future__ import annotations

from dataclasses import dataclass
import math
import os
from pathlib import Path

MAX_PAYLOAD_BYTES = 256 * 1024  # 262,144 bytes (256 KiB)


@dataclass(frozen=True)
class SyncConfig:
    """Validated runtime configuration for WebhookSyncEngine."""

    db_path: Path
    signing_secret: str
    max_skew_seconds: int = 300
    max_attempts: int = 3
    base_backoff_seconds: float = 5.0
    max_backoff_seconds: float = 300.0
    max_payload_bytes: int = MAX_PAYLOAD_BYTES
    http_host: str = "127.0.0.1"
    http_port: int = 8080

    def __post_init__(self) -> None:
        if not self.signing_secret or not isinstance(self.signing_secret, str):
            raise ValueError("signing_secret must be a non-empty string")
        if self.max_skew_seconds < 0:
            raise ValueError("max_skew_seconds must be >= 0")
        if self.max_attempts < 1:
            raise ValueError("max_attempts must be >= 1")
        if not math.isfinite(self.base_backoff_seconds) or self.base_backoff_seconds <= 0:
            raise ValueError("base_backoff_seconds must be a finite positive number")
        if not math.isfinite(self.max_backoff_seconds) or self.max_backoff_seconds < self.base_backoff_seconds:
            raise ValueError("max_backoff_seconds must be >= base_backoff_seconds")
        if self.max_payload_bytes < 1 or self.max_payload_bytes > MAX_PAYLOAD_BYTES:
            raise ValueError(f"max_payload_bytes must be between 1 and {MAX_PAYLOAD_BYTES}")
        if not (0 <= self.http_port <= 65535):
            raise ValueError("http_port must be between 0 and 65535")

    @classmethod
    def from_env(cls, env: dict[str, str] | None = None) -> "SyncConfig":
        source = os.environ if env is None else env
        return cls(
            db_path=Path(source.get("WEBHOOK_DB_PATH", "./data/webhook_sync.sqlite3")),
            signing_secret=source.get("WEBHOOK_SIGNING_SECRET", "CHANGE_ME_LOCAL_HMAC_SECRET"),
            max_skew_seconds=int(source.get("WEBHOOK_MAX_SKEW_SECONDS", "300")),
            max_attempts=int(source.get("WEBHOOK_MAX_ATTEMPTS", "3")),
            base_backoff_seconds=float(source.get("WEBHOOK_BASE_BACKOFF_SECONDS", "5.0")),
            max_backoff_seconds=float(source.get("WEBHOOK_MAX_BACKOFF_SECONDS", "300.0")),
            max_payload_bytes=int(source.get("WEBHOOK_MAX_PAYLOAD_BYTES", str(MAX_PAYLOAD_BYTES))),
            http_host=source.get("WEBHOOK_HTTP_HOST", "127.0.0.1"),
            http_port=int(source.get("WEBHOOK_HTTP_PORT", "8080")),
        )
