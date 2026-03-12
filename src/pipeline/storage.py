from __future__ import annotations

from datetime import datetime
import json
from pathlib import Path
import sqlite3
from typing import Any


class DataLakeWriter:
    def __init__(self, base_path: str | Path) -> None:
        self.base_path = Path(base_path)
        self.base_path.mkdir(parents=True, exist_ok=True)

    def write_raw(self, event_payload: dict[str, Any]) -> None:
        self._append_jsonl(layer="raw", event_payload=event_payload)

    def write_processed(self, event_payload: dict[str, Any]) -> None:
        self._append_jsonl(layer="processed", event_payload=event_payload)

    def write_rejected(self, event_payload: dict[str, Any], errors: list[str]) -> None:
        payload = {"errors": errors, "event": event_payload}
        self._append_jsonl(layer="rejected", event_payload=payload)

    def _append_jsonl(self, layer: str, event_payload: dict[str, Any]) -> None:
        now = datetime.utcnow()
        file_path = (
            self.base_path
            / layer
            / f"year={now.year:04d}"
            / f"month={now.month:02d}"
            / f"day={now.day:02d}"
            / "events.jsonl"
        )
        file_path.parent.mkdir(parents=True, exist_ok=True)
        with file_path.open("a", encoding="utf-8") as f:
            f.write(json.dumps(event_payload, ensure_ascii=True) + "\n")


class DataWarehouse:
    def __init__(self, db_path: str | Path) -> None:
        self.db_path = Path(db_path)
        self.db_path.parent.mkdir(parents=True, exist_ok=True)
        self._init_schema()

    def _conn(self) -> sqlite3.Connection:
        return sqlite3.connect(self.db_path)

    def _init_schema(self) -> None:
        with self._conn() as conn:
            conn.execute(
                """
                CREATE TABLE IF NOT EXISTS dim_user (
                    user_sk INTEGER PRIMARY KEY AUTOINCREMENT,
                    user_id TEXT UNIQUE NOT NULL
                )
                """
            )
            conn.execute(
                """
                CREATE TABLE IF NOT EXISTS dim_conversation (
                    conversation_sk INTEGER PRIMARY KEY AUTOINCREMENT,
                    conversation_id TEXT UNIQUE NOT NULL
                )
                """
            )
            conn.execute(
                """
                CREATE TABLE IF NOT EXISTS dim_date (
                    date_sk INTEGER PRIMARY KEY,
                    date_value TEXT UNIQUE NOT NULL,
                    year INTEGER NOT NULL,
                    month INTEGER NOT NULL,
                    day INTEGER NOT NULL
                )
                """
            )
            conn.execute(
                """
                CREATE TABLE IF NOT EXISTS fact_chat_event (
                    event_id TEXT PRIMARY KEY,
                    user_sk INTEGER NOT NULL,
                    conversation_sk INTEGER NOT NULL,
                    date_sk INTEGER NOT NULL,
                    source TEXT NOT NULL,
                    message_length INTEGER NOT NULL,
                    message_word_count INTEGER NOT NULL,
                    has_url INTEGER NOT NULL,
                    timestamp_utc TEXT NOT NULL,
                    processed_at TEXT NOT NULL,
                    FOREIGN KEY (user_sk) REFERENCES dim_user(user_sk),
                    FOREIGN KEY (conversation_sk) REFERENCES dim_conversation(conversation_sk),
                    FOREIGN KEY (date_sk) REFERENCES dim_date(date_sk)
                )
                """
            )

    def load_event(self, enriched_event: dict[str, Any]) -> None:
        date_value = str(enriched_event["event_date"])
        year, month, day = [int(x) for x in date_value.split("-")]
        date_sk = int(f"{year:04d}{month:02d}{day:02d}")

        with self._conn() as conn:
            conn.execute(
                "INSERT OR IGNORE INTO dim_user (user_id) VALUES (?)",
                (enriched_event["user_id"],),
            )
            conn.execute(
                "INSERT OR IGNORE INTO dim_conversation (conversation_id) VALUES (?)",
                (enriched_event["conversation_id"],),
            )
            conn.execute(
                """
                INSERT OR IGNORE INTO dim_date (date_sk, date_value, year, month, day)
                VALUES (?, ?, ?, ?, ?)
                """,
                (date_sk, date_value, year, month, day),
            )

            user_sk = conn.execute(
                "SELECT user_sk FROM dim_user WHERE user_id = ?",
                (enriched_event["user_id"],),
            ).fetchone()[0]
            conversation_sk = conn.execute(
                "SELECT conversation_sk FROM dim_conversation WHERE conversation_id = ?",
                (enriched_event["conversation_id"],),
            ).fetchone()[0]

            conn.execute(
                """
                INSERT OR REPLACE INTO fact_chat_event (
                    event_id, user_sk, conversation_sk, date_sk, source,
                    message_length, message_word_count, has_url, timestamp_utc, processed_at
                ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                """,
                (
                    enriched_event["event_id"],
                    user_sk,
                    conversation_sk,
                    date_sk,
                    enriched_event["source"],
                    int(enriched_event["message_length"]),
                    int(enriched_event["message_word_count"]),
                    1 if enriched_event["has_url"] else 0,
                    enriched_event["timestamp"],
                    enriched_event["processed_at"],
                ),
            )
