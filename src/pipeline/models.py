from __future__ import annotations

from dataclasses import dataclass, asdict
from datetime import datetime, timezone
from typing import Any
import uuid

REQUIRED_FIELDS = {
    "event_id",
    "timestamp",
    "user_id",
    "conversation_id",
    "message",
    "source",
}


@dataclass(slots=True)
class ChatEvent:
    event_id: str
    timestamp: str
    user_id: str
    conversation_id: str
    message: str
    source: str
    metadata: dict[str, Any]

    @classmethod
    def create(
        cls,
        user_id: str,
        conversation_id: str,
        message: str,
        source: str,
        metadata: dict[str, Any] | None = None,
    ) -> "ChatEvent":
        return cls(
            event_id=str(uuid.uuid4()),
            timestamp=datetime.now(tz=timezone.utc).isoformat(),
            user_id=user_id,
            conversation_id=conversation_id,
            message=message,
            source=source,
            metadata=metadata or {},
        )

    def to_dict(self) -> dict[str, Any]:
        return asdict(self)


@dataclass(slots=True)
class ValidationResult:
    is_valid: bool
    errors: list[str]


def validate_event_payload(payload: dict[str, Any]) -> ValidationResult:
    errors: list[str] = []

    missing = REQUIRED_FIELDS.difference(payload.keys())
    if missing:
        errors.append(f"missing_fields={sorted(missing)}")

    if payload.get("message") is not None and not isinstance(payload.get("message"), str):
        errors.append("message_must_be_string")

    if payload.get("timestamp"):
        try:
            datetime.fromisoformat(str(payload["timestamp"]).replace("Z", "+00:00"))
        except ValueError:
            errors.append("invalid_timestamp")

    return ValidationResult(is_valid=not errors, errors=errors)
