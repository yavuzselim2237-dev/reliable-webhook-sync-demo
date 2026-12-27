"""Lightweight stdlib HTTP server adapter exposing webhook ingestion, DLQ replay, health, and metrics."""
from __future__ import annotations

from http import HTTPStatus
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
import json
from typing import Any

from .engine import WebhookSyncEngine

STATUS_TO_HTTP: dict[str, int] = {
    "SYNCED": HTTPStatus.OK,
    "DUPLICATE_SUPPRESSED": HTTPStatus.OK,
    "RETRY_SCHEDULED": HTTPStatus.ACCEPTED,
    "REJECTED_INVALID": HTTPStatus.BAD_REQUEST,
    "AUTH_REJECTED": HTTPStatus.UNAUTHORIZED,
    "PAYLOAD_CONFLICT": HTTPStatus.CONFLICT,
    "SCHEMA_QUARANTINED": HTTPStatus.UNPROCESSABLE_ENTITY,
    "DEAD_LETTERED": HTTPStatus.SERVICE_UNAVAILABLE,
}


class WebhookHTTPHandler(BaseHTTPRequestHandler):
    """HTTP transport adapter delegating directly to WebhookSyncEngine."""

    engine: WebhookSyncEngine  # Bound by create_webhook_http_server
    protocol_version = "HTTP/1.1"

    def log_message(self, format: str, *args: Any) -> None:  # noqa: A002
        # Suppress default stderr HTTP access logs; structured JSON logs live in engine.logger.
        return

    def _send_json(self, status_code: int, payload: dict[str, Any]) -> None:
        encoded = json.dumps(payload, sort_keys=True).encode("utf-8")
        self.send_response(status_code)
        self.send_header("Content-Type", "application/json; charset=utf-8")
        self.send_header("Content-Length", str(len(encoded)))
        self.send_header("X-Content-Type-Options", "nosniff")
        self.end_headers()
        self.wfile.write(encoded)

    def _read_body_capped(self) -> tuple[bytes | None, str | None]:
        raw_len = self.headers.get("Content-Length")
        if raw_len is None:
            return None, "Missing Content-Length header"
        try:
            content_length = int(raw_len)
        except ValueError:
            return None, "Invalid Content-Length header"
        if content_length < 0:
            return None, "Negative Content-Length header"
        max_bytes = self.engine.config.max_payload_bytes
        if content_length > max_bytes:
            return None, f"Payload exceeds {max_bytes} byte limit"
        return self.rfile.read(content_length), None

    def do_GET(self) -> None:  # noqa: N802
        if self.path == "/v1/health":
            self._send_json(HTTPStatus.OK, self.engine.get_health_status())
            return
        if self.path == "/v1/metrics":
            self._send_json(HTTPStatus.OK, self.engine.get_metrics_summary().to_dict())
            return
        self._send_json(HTTPStatus.NOT_FOUND, {"error": "Not found"})

    def do_POST(self) -> None:  # noqa: N802
        if self.path == "/v1/webhooks/orders":
            body, read_err = self._read_body_capped()
            if read_err is not None or body is None:
                self._send_json(
                    HTTPStatus.BAD_REQUEST,
                    {"status": "REJECTED_INVALID", "errors": [read_err or "Invalid body"]},
                )
                return

            tenant_id = self.headers.get("X-Tenant-Id", "")
            event_id = self.headers.get("X-Event-Id", "")
            signature = self.headers.get("X-Webhook-Signature", "")
            timestamp = self.headers.get("X-Webhook-Timestamp", "")
            result = self.engine.ingest_webhook(
                tenant_id=tenant_id,
                event_id=event_id,
                raw_body=body,
                signature=signature,
                timestamp=timestamp,
            )
            code = STATUS_TO_HTTP.get(result.status, HTTPStatus.INTERNAL_SERVER_ERROR)
            self._send_json(code, result.to_dict())
            return

        if self.path == "/v1/dlq/replay":
            body, read_err = self._read_body_capped()
            if read_err is not None or body is None:
                self._send_json(
                    HTTPStatus.BAD_REQUEST,
                    {"status": "REJECTED_INVALID", "errors": [read_err or "Invalid body"]},
                )
                return
            try:
                req = json.loads(body.decode("utf-8"))
            except (UnicodeDecodeError, json.JSONDecodeError):
                self._send_json(
                    HTTPStatus.BAD_REQUEST,
                    {"status": "REJECTED_INVALID", "errors": ["Malformed JSON request"]},
                )
                return
            tenant_id = str(req.get("tenant_id") or "").strip()
            event_id = str(req.get("event_id") or "").strip()
            result = self.engine.replay_dead_letter(tenant_id=tenant_id, event_id=event_id)
            code = STATUS_TO_HTTP.get(result.status, HTTPStatus.INTERNAL_SERVER_ERROR)
            self._send_json(code, result.to_dict())
            return

        self._send_json(HTTPStatus.NOT_FOUND, {"error": "Not found"})


def create_webhook_http_server(
    engine: WebhookSyncEngine,
    *,
    host: str | None = None,
    port: int | None = None,
) -> ThreadingHTTPServer:
    """Create a ThreadingHTTPServer bound to the supplied WebhookSyncEngine."""
    bind_host = engine.config.http_host if host is None else host
    bind_port = engine.config.http_port if port is None else port

    class _BoundHandler(WebhookHTTPHandler):
        pass

    _BoundHandler.engine = engine
    return ThreadingHTTPServer((bind_host, bind_port), _BoundHandler)
