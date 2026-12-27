"""Isolated SQLite WAL persistence layer using strictly parameterized queries."""
from __future__ import annotations

from contextlib import contextmanager
import json
from pathlib import Path
import sqlite3
import threading
from typing import Any, Iterator


class SQLiteSyncStore:
    """
    SQLite-backed state store with WAL journaling and 4 normalized operational tables:
      - events
      - dead_letter_queue
      - schema_quarantine
      - replay_audit

    Supports both per-operation connections (safe default when not used as a context manager)
    and thread-local persistent connections when entered via `with store:` / `with engine:`.
    """

    def __init__(self, db_path: Path | str) -> None:
        self.db_path = Path(db_path)
        self.db_path.parent.mkdir(parents=True, exist_ok=True)
        self._session_active = False
        self._local = threading.local()
        self._open_connections: list[sqlite3.Connection] = []
        self._lock = threading.Lock()
        self._init_schema()

    def _new_connection(self) -> sqlite3.Connection:
        conn = sqlite3.connect(str(self.db_path), timeout=5.0)
        conn.row_factory = sqlite3.Row
        conn.execute("PRAGMA synchronous=NORMAL")
        conn.execute("PRAGMA foreign_keys=ON")
        return conn

    def open_session(self) -> None:
        self._session_active = True

    def close(self) -> None:
        self._session_active = False
        with self._lock:
            for conn in self._open_connections:
                try:
                    conn.close()
                except sqlite3.Error:
                    pass
            self._open_connections.clear()
        self._local = threading.local()

    def __enter__(self) -> "SQLiteSyncStore":
        self.open_session()
        return self

    def __exit__(self, exc_type: Any, exc: Any, tb: Any) -> None:
        self.close()

    @contextmanager
    def connection(self) -> Iterator[sqlite3.Connection]:
        if self._session_active:
            conn = getattr(self._local, "conn", None)
            if conn is None:
                conn = self._new_connection()
                self._local.conn = conn
                with self._lock:
                    self._open_connections.append(conn)
            yield conn
            return

        conn = self._new_connection()
        try:
            yield conn
        finally:
            conn.close()

    def connect(self) -> sqlite3.Connection:
        return self._new_connection()

    def _init_schema(self) -> None:
        conn = self.connect()
        try:
            conn.executescript(
                """
                PRAGMA journal_mode=WAL;
                CREATE TABLE IF NOT EXISTS events (
                    tenant_id TEXT NOT NULL,
                    event_id TEXT NOT NULL,
                    payload_sha256 TEXT NOT NULL,
                    status TEXT NOT NULL,
                    normalized_json TEXT,
                    attempts INTEGER NOT NULL DEFAULT 0,
                    next_retry_at REAL,
                    last_error TEXT,
                    updated_at TEXT NOT NULL,
                    PRIMARY KEY (tenant_id, event_id)
                );
                CREATE INDEX IF NOT EXISTS idx_events_retry_due
                    ON events (status, next_retry_at);
                CREATE TABLE IF NOT EXISTS dead_letter_queue (
                    id INTEGER PRIMARY KEY AUTOINCREMENT,
                    tenant_id TEXT NOT NULL,
                    event_id TEXT NOT NULL,
                    normalized_json TEXT NOT NULL,
                    attempts INTEGER NOT NULL,
                    failure_reason TEXT NOT NULL,
                    status TEXT NOT NULL DEFAULT 'PENDING_REPLAY',
                    created_at TEXT NOT NULL,
                    replayed_at TEXT,
                    UNIQUE (tenant_id, event_id)
                );
                CREATE TABLE IF NOT EXISTS schema_quarantine (
                    id INTEGER PRIMARY KEY AUTOINCREMENT,
                    tenant_id TEXT NOT NULL,
                    event_id TEXT NOT NULL,
                    raw_payload TEXT NOT NULL,
                    reasons_json TEXT NOT NULL,
                    created_at TEXT NOT NULL
                );
                CREATE TABLE IF NOT EXISTS replay_audit (
                    id INTEGER PRIMARY KEY AUTOINCREMENT,
                    tenant_id TEXT NOT NULL,
                    event_id TEXT NOT NULL,
                    outcome TEXT NOT NULL,
                    detail TEXT NOT NULL,
                    replayed_at TEXT NOT NULL
                );
                """
            )
            conn.commit()
        finally:
            conn.close()

    def get_event(self, tenant_id: str, event_id: str) -> dict[str, Any] | None:
        conn = self.connect()
        try:
            row = conn.execute(
                "SELECT tenant_id, event_id, payload_sha256, status, normalized_json, attempts, next_retry_at, last_error, updated_at "
                "FROM events WHERE tenant_id = ? AND event_id = ?",
                (tenant_id, event_id),
            ).fetchone()
            if row is None:
                return None
            data = dict(row)
            if data["normalized_json"]:
                data["normalized_order"] = json.loads(data["normalized_json"])
            else:
                data["normalized_order"] = None
            return data
        finally:
            conn.close()

    def list_dead_letters(self, *, status: str | None = None, tenant_id: str | None = None) -> list[dict[str, Any]]:
        conn = self.connect()
        try:
            clauses: list[str] = []
            params: list[Any] = []
            if status is not None:
                clauses.append("status = ?")
                params.append(status)
            if tenant_id is not None:
                clauses.append("tenant_id = ?")
                params.append(tenant_id)
            where = f"WHERE {' AND '.join(clauses)}" if clauses else ""
            rows = conn.execute(
                f"SELECT id, tenant_id, event_id, normalized_json, attempts, failure_reason, status, created_at, replayed_at "
                f"FROM dead_letter_queue {where} ORDER BY id ASC",
                tuple(params),
            ).fetchall()
            results: list[dict[str, Any]] = []
            for row in rows:
                item = dict(row)
                item["normalized_order"] = json.loads(item["normalized_json"])
                results.append(item)
            return results
        finally:
            conn.close()

    def list_quarantined(self, *, tenant_id: str | None = None) -> list[dict[str, Any]]:
        conn = self.connect()
        try:
            if tenant_id is not None:
                rows = conn.execute(
                    "SELECT id, tenant_id, event_id, raw_payload, reasons_json, created_at "
                    "FROM schema_quarantine WHERE tenant_id = ? ORDER BY id ASC",
                    (tenant_id,),
                ).fetchall()
            else:
                rows = conn.execute(
                    "SELECT id, tenant_id, event_id, raw_payload, reasons_json, created_at "
                    "FROM schema_quarantine ORDER BY id ASC"
                ).fetchall()
            results: list[dict[str, Any]] = []
            for row in rows:
                item = dict(row)
                item["reasons"] = json.loads(item["reasons_json"])
                results.append(item)
            return results
        finally:
            conn.close()

    def list_replay_audit(self, *, tenant_id: str | None = None) -> list[dict[str, Any]]:
        conn = self.connect()
        try:
            if tenant_id is not None:
                rows = conn.execute(
                    "SELECT id, tenant_id, event_id, outcome, detail, replayed_at "
                    "FROM replay_audit WHERE tenant_id = ? ORDER BY id ASC",
                    (tenant_id,),
                ).fetchall()
            else:
                rows = conn.execute(
                    "SELECT id, tenant_id, event_id, outcome, detail, replayed_at "
                    "FROM replay_audit ORDER BY id ASC"
                ).fetchall()
            return [dict(row) for row in rows]
        finally:
            conn.close()

    def get_counts(self) -> dict[str, int]:
        conn = self.connect()
        try:
            return {
                "events": int(conn.execute("SELECT COUNT(*) FROM events").fetchone()[0]),
                "dead_letter_pending": int(
                    conn.execute("SELECT COUNT(*) FROM dead_letter_queue WHERE status = 'PENDING_REPLAY'").fetchone()[0]
                ),
                "dead_letter_replayed": int(
                    conn.execute("SELECT COUNT(*) FROM dead_letter_queue WHERE status = 'REPLAYED'").fetchone()[0]
                ),
                "schema_quarantine": int(conn.execute("SELECT COUNT(*) FROM schema_quarantine").fetchone()[0]),
                "replay_audit": int(conn.execute("SELECT COUNT(*) FROM replay_audit").fetchone()[0]),
                "replay_success": int(
                    conn.execute("SELECT COUNT(*) FROM replay_audit WHERE outcome = 'SYNCED'").fetchone()[0]
                ),
                "replay_failed": int(
                    conn.execute("SELECT COUNT(*) FROM replay_audit WHERE outcome = 'FAILED'").fetchone()[0]
                ),
            }
        finally:
            conn.close()

    def get_event_status_breakdown(self) -> dict[str, int]:
        conn = self.connect()
        try:
            rows = conn.execute("SELECT status, COUNT(*) AS cnt FROM events GROUP BY status").fetchall()
            return {str(row["status"]): int(row["cnt"]) for row in rows}
        finally:
            conn.close()
