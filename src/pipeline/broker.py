from __future__ import annotations

from abc import ABC, abstractmethod
from datetime import datetime, timezone
import json
import sqlite3
from pathlib import Path
from typing import Any


class MessageBroker(ABC):
    @abstractmethod
    def publish(self, payload: dict[str, Any]) -> None:
        raise NotImplementedError

    @abstractmethod
    def poll(self, batch_size: int = 100) -> list[dict[str, Any]]:
        raise NotImplementedError

    @abstractmethod
    def ack(self, event_ids: list[str]) -> None:
        raise NotImplementedError

    @abstractmethod
    def nack(self, event_ids: list[str]) -> None:
        raise NotImplementedError


class SQLiteMessageBroker(MessageBroker):
    def __init__(self, db_path: str | Path) -> None:
        self.db_path = Path(db_path)
        self.db_path.parent.mkdir(parents=True, exist_ok=True)
        self._init_db()

    def _get_conn(self) -> sqlite3.Connection:
        return sqlite3.connect(self.db_path)

    def _init_db(self) -> None:
        with self._get_conn() as conn:
            conn.execute(
                """
                CREATE TABLE IF NOT EXISTS broker_events (
                    event_id TEXT PRIMARY KEY,
                    payload_json TEXT NOT NULL,
                    status TEXT NOT NULL DEFAULT 'pending',
                    attempts INTEGER NOT NULL DEFAULT 0,
                    created_at TEXT NOT NULL,
                    updated_at TEXT NOT NULL
                )
                """
            )
            conn.execute(
                "CREATE INDEX IF NOT EXISTS idx_broker_status_created ON broker_events(status, created_at)"
            )

    def publish(self, payload: dict[str, Any]) -> None:
        now = datetime.now(tz=timezone.utc).isoformat()
        event_id = str(payload["event_id"])
        with self._get_conn() as conn:
            conn.execute(
                """
                INSERT OR REPLACE INTO broker_events (event_id, payload_json, status, attempts, created_at, updated_at)
                VALUES (?, ?, 'pending', 0, ?, ?)
                """,
                (event_id, json.dumps(payload, ensure_ascii=True), now, now),
            )

    def poll(self, batch_size: int = 100) -> list[dict[str, Any]]:
        with self._get_conn() as conn:
            rows = conn.execute(
                """
                SELECT event_id, payload_json
                FROM broker_events
                WHERE status = 'pending'
                ORDER BY created_at ASC
                LIMIT ?
                """,
                (batch_size,),
            ).fetchall()

            event_ids = [r[0] for r in rows]
            if event_ids:
                placeholders = ",".join("?" for _ in event_ids)
                now = datetime.now(tz=timezone.utc).isoformat()
                conn.execute(
                    f"""
                    UPDATE broker_events
                    SET status = 'processing', attempts = attempts + 1, updated_at = ?
                    WHERE event_id IN ({placeholders})
                    """,
                    (now, *event_ids),
                )

        return [json.loads(row[1]) for row in rows]

    def ack(self, event_ids: list[str]) -> None:
        if not event_ids:
            return
        placeholders = ",".join("?" for _ in event_ids)
        now = datetime.now(tz=timezone.utc).isoformat()
        with self._get_conn() as conn:
            conn.execute(
                f"""
                UPDATE broker_events
                SET status = 'done', updated_at = ?
                WHERE event_id IN ({placeholders})
                """,
                (now, *event_ids),
            )

    def nack(self, event_ids: list[str]) -> None:
        if not event_ids:
            return
        placeholders = ",".join("?" for _ in event_ids)
        now = datetime.now(tz=timezone.utc).isoformat()
        with self._get_conn() as conn:
            conn.execute(
                f"""
                UPDATE broker_events
                SET status = 'pending', updated_at = ?
                WHERE event_id IN ({placeholders})
                """,
                (now, *event_ids),
            )

    def counts_by_status(self) -> dict[str, int]:
        with self._get_conn() as conn:
            rows = conn.execute(
                "SELECT status, COUNT(*) FROM broker_events GROUP BY status"
            ).fetchall()
        return {status: count for status, count in rows}
