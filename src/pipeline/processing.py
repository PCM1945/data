from __future__ import annotations

from datetime import datetime, timezone
import re
from typing import Any


class EventProcessor:
    URL_PATTERN = re.compile(r"https?://", re.IGNORECASE)

    def process(self, event_payload: dict[str, Any]) -> dict[str, Any]:
        normalized_ts = self._normalize_timestamp(str(event_payload["timestamp"]))
        message = str(event_payload.get("message", ""))

        enriched: dict[str, Any] = {
            **event_payload,
            "timestamp": normalized_ts,
            "event_date": normalized_ts[:10],
            "message_length": len(message),
            "message_word_count": len(message.split()),
            "has_url": bool(self.URL_PATTERN.search(message)),
            "processed_at": datetime.now(tz=timezone.utc).isoformat(),
        }
        return enriched

    def _normalize_timestamp(self, ts: str) -> str:
        parsed = datetime.fromisoformat(ts.replace("Z", "+00:00"))
        return parsed.astimezone(timezone.utc).isoformat()
