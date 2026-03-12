from __future__ import annotations

import argparse
from pathlib import Path

from src.pipeline.analytics import top_users_by_events, url_message_rate, volume_by_day
from src.pipeline.broker import SQLiteMessageBroker
from src.pipeline.consumer import PipelineConsumer
from src.pipeline.processing import EventProcessor
from src.pipeline.producer import ChatEventProducer
from src.pipeline.storage import DataLakeWriter, DataWarehouse


def build_components(base_runtime_path: Path):
    broker = SQLiteMessageBroker(base_runtime_path / "broker" / "broker.db")
    producer = ChatEventProducer(source_name="chat_api", broker=broker)
    data_lake = DataLakeWriter(base_runtime_path / "data_lake")
    warehouse = DataWarehouse(base_runtime_path / "data_warehouse" / "warehouse.db")
    consumer = PipelineConsumer(
        broker=broker,
        processor=EventProcessor(),
        data_lake=data_lake,
        data_warehouse=warehouse,
    )
    return broker, producer, consumer, warehouse


def run_pipeline(generate: int, batch_size: int, runtime_dir: Path) -> None:
    broker, producer, consumer, warehouse = build_components(runtime_dir)

    if generate > 0:
        producer.generate_sample_events(total=generate)

    total_processed = 0
    total_rejected = 0
    total_failed = 0

    while True:
        stats = consumer.run_once(batch_size=batch_size)
        total_processed += stats.processed
        total_rejected += stats.rejected
        total_failed += stats.failed

        if stats.polled == 0:
            break

    print("Pipeline finished")
    print(f"Processed: {total_processed}")
    print(f"Rejected: {total_rejected}")
    print(f"Failed: {total_failed}")
    print(f"Broker status: {broker.counts_by_status()}")

    warehouse_db = runtime_dir / "data_warehouse" / "warehouse.db"
    print("Top users:")
    for user_id, total in top_users_by_events(warehouse_db, limit=5):
        print(f"  - {user_id}: {total}")

    print("Volume by day:")
    for day, total in volume_by_day(warehouse_db):
        print(f"  - {day}: {total}")

    print(f"URL message rate: {url_message_rate(warehouse_db) * 100:.2f}%")


def run_analytics_only(runtime_dir: Path) -> None:
    warehouse_db = runtime_dir / "data_warehouse" / "warehouse.db"
    if not warehouse_db.exists():
        print("Warehouse not found. Run pipeline first.")
        return

    print("Top users:")
    for user_id, total in top_users_by_events(warehouse_db, limit=10):
        print(f"  - {user_id}: {total}")

    print("Volume by day:")
    for day, total in volume_by_day(warehouse_db):
        print(f"  - {day}: {total}")

    print(f"URL message rate: {url_message_rate(warehouse_db) * 100:.2f}%")


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="Event-driven analytics pipeline")
    parser.add_argument("--generate", type=int, default=100, help="Number of sample events to generate")
    parser.add_argument("--batch-size", type=int, default=25, help="Consumer batch size")
    parser.add_argument(
        "--runtime-dir",
        type=str,
        default="runtime",
        help="Output directory for broker, data lake, and warehouse",
    )
    parser.add_argument(
        "--analytics-only",
        action="store_true",
        help="Only run warehouse analytics queries",
    )
    return parser.parse_args()


def main() -> None:
    args = parse_args()
    runtime_dir = Path(args.runtime_dir)

    if args.analytics_only:
        run_analytics_only(runtime_dir)
        return

    run_pipeline(generate=args.generate, batch_size=args.batch_size, runtime_dir=runtime_dir)


if __name__ == "__main__":
    main()
