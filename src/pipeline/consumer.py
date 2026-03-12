from __future__ import annotations

from dataclasses import dataclass
from typing import Any

from .broker import MessageBroker
from .models import validate_event_payload
from .processing import EventProcessor
from .storage import DataLakeWriter, DataWarehouse


@dataclass(slots=True)
class ConsumeStats:
    polled: int = 0
    processed: int = 0
    rejected: int = 0
    failed: int = 0


class PipelineConsumer:
    def __init__(
        self,
        broker: MessageBroker,
        processor: EventProcessor,
        data_lake: DataLakeWriter,
        data_warehouse: DataWarehouse,
    ) -> None:
        self.broker = broker
        self.processor = processor
        self.data_lake = data_lake
        self.data_warehouse = data_warehouse

    def run_once(self, batch_size: int = 100) -> ConsumeStats:
        events = self.broker.poll(batch_size=batch_size)
        stats = ConsumeStats(polled=len(events))

        ack_ids: list[str] = []
        nack_ids: list[str] = []

        for event in events:
            event_id = str(event.get("event_id", ""))
            try:
                validation = validate_event_payload(event)
                if not validation.is_valid:
                    stats.rejected += 1
                    self.data_lake.write_rejected(event_payload=event, errors=validation.errors)
                    ack_ids.append(event_id)
                    continue

                self.data_lake.write_raw(event)
                enriched = self.processor.process(event)
                self.data_lake.write_processed(enriched)
                self.data_warehouse.load_event(enriched)

                stats.processed += 1
                ack_ids.append(event_id)
            except Exception:
                stats.failed += 1
                nack_ids.append(event_id)

        self.broker.ack([x for x in ack_ids if x])
        self.broker.nack([x for x in nack_ids if x])
        return stats
