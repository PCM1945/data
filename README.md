# Event Pipeline in Python

This project implements an event-driven data pipeline with the following layers:

1. Producers: systems that generate events from chat interactions.
2. Message Broker: decouples producers and consumers with durable storage.
3. Consumers: continuously read and validate broker events.
4. Processing and Enrichment: normalize and enrich events for analytics.
5. Data Lake: stores raw and processed events as historical records.
6. Data Warehouse: stores analytical tables in a star-like model.
7. Analytics: runs SQL queries to extract insights.

## Architecture

- Producer -> Broker (SQLite-backed queue)
- Consumer -> Validation -> Enrichment
- Consumer -> Data Lake (JSONL)
- Consumer -> Data Warehouse (SQLite)
- BI tools can connect to the warehouse database file

## Quick start

```bash
python -m venv .venv
.venv\Scripts\activate
pip install -r requirements.txt
python app.py --generate 120 --batch-size 25
```

## Main outputs

- Broker DB: `runtime/broker/broker.db`
- Data Lake: `runtime/data_lake/`
- Warehouse DB: `runtime/data_warehouse/warehouse.db`

## Run sample analytics

```bash
python app.py --analytics-only
```

## Notes

- This implementation uses SQLite for local portability and easy execution.
- The broker abstraction can be extended to Kafka or RabbitMQ.
- Data lake stores JSONL by default; optional parquet export can be added later.
