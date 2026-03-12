from __future__ import annotations

from random import choice, randint
from typing import Iterable

from .broker import MessageBroker
from .models import ChatEvent


class ChatEventProducer:
    def __init__(self, source_name: str, broker: MessageBroker) -> None:
        self.source_name = source_name
        self.broker = broker

    def publish_message(
        self,
        user_id: str,
        conversation_id: str,
        message: str,
        metadata: dict | None = None,
    ) -> str:
        event = ChatEvent.create(
            user_id=user_id,
            conversation_id=conversation_id,
            message=message,
            source=self.source_name,
            metadata=metadata,
        )
        payload = event.to_dict()
        self.broker.publish(payload)
        return event.event_id

    def generate_sample_events(self, total: int) -> list[str]:
        users = [f"user_{i:03d}" for i in range(1, 16)]
        conversations = [f"conv_{i:03d}" for i in range(1, 31)]
        messages: Iterable[str] = (
            "hello, i need support",
            "can i change my plan?",
            "thanks for your help",
            "please send me the invoice",
            "my app is not loading",
            "what are your business hours?",
            "i want to talk to an agent",
            "check this link https://example.com/help",
        )
        message_pool = list(messages)

        event_ids: list[str] = []
        for _ in range(total):
            event_id = self.publish_message(
                user_id=choice(users),
                conversation_id=choice(conversations),
                message=choice(message_pool),
                metadata={"channel": choice(["web", "mobile", "bot"]), "priority": randint(1, 3)},
            )
            event_ids.append(event_id)
        return event_ids
