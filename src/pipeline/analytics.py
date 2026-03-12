from __future__ import annotations

from pathlib import Path
import sqlite3


def top_users_by_events(db_path: str | Path, limit: int = 10) -> list[tuple[str, int]]:
    with sqlite3.connect(db_path) as conn:
        return conn.execute(
            """
            SELECT du.user_id, COUNT(*) AS total_events
            FROM fact_chat_event f
            JOIN dim_user du ON du.user_sk = f.user_sk
            GROUP BY du.user_id
            ORDER BY total_events DESC
            LIMIT ?
            """,
            (limit,),
        ).fetchall()


def volume_by_day(db_path: str | Path) -> list[tuple[str, int]]:
    with sqlite3.connect(db_path) as conn:
        return conn.execute(
            """
            SELECT dd.date_value, COUNT(*) AS total_events
            FROM fact_chat_event f
            JOIN dim_date dd ON dd.date_sk = f.date_sk
            GROUP BY dd.date_value
            ORDER BY dd.date_value ASC
            """
        ).fetchall()


def url_message_rate(db_path: str | Path) -> float:
    with sqlite3.connect(db_path) as conn:
        row = conn.execute(
            """
            SELECT
                COALESCE(AVG(CASE WHEN has_url = 1 THEN 1.0 ELSE 0.0 END), 0.0)
            FROM fact_chat_event
            """
        ).fetchone()
        return float(row[0]) if row and row[0] is not None else 0.0
