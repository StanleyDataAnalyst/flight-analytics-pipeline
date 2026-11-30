# Flight Analytics Pipeline

A small end-to-end streaming data pipeline: **Kafka → Spark Structured Streaming → Delta Lake (bronze / silver / quarantine) → Streamlit dashboard**, started with one command.

> The flight events are **simulated** (`src/events.py`). They are internally consistent (status, delay and departure times agree) and ~3% of events are deliberately corrupted to exercise the data-quality layer.

## Architecture

```mermaid
flowchart LR
    P[producer.py<br/>simulated flights] -->|JSON events| K[(Kafka<br/>topic: flights)]
    K --> S[Spark Structured Streaming]
    S --> B[(bronze<br/>raw records)]
    S --> V[(silver<br/>validated + de-duplicated)]
    S --> Q[(quarantine<br/>failed validation)]
    V --> D[Streamlit dashboard]
    Q --> D
    B --> D
```

| Layer | Content |
|---|---|
| bronze | Raw Kafka records, untouched, so everything can be replayed |
| silver | Parsed JSON, rules applied (see below), duplicates dropped, timestamps typed |
| quarantine | Records failing validation, kept with the raw payload |

**Validation rules:** `event_id`, `flight_id`, `airline`, `origin`, `destination` not null; `0 <= delay_minutes <= 1440`. Unparseable JSON also lands in quarantine.

## Run it

Requirements: Docker with Compose v2. The first start downloads Spark's Kafka/Delta packages from Maven (cached in a volume), so it needs internet and takes a few minutes.

```bash
docker compose up --build
```

Open http://localhost:8501 (the dashboard refreshes every 5 seconds). Stop with `docker compose down` (add `-v` to wipe data).

Run the tests locally:

```bash
pip install -r requirements-dev.txt
pytest -q
```

## Design decisions

- **Medallion layout**: raw data is preserved in bronze, so a bug in silver logic can be fixed by reprocessing.
- **Checkpoints**: each stream has its own checkpoint, so it resumes after a restart without reprocessing.
- **De-duplication**: Kafka delivers at least once, so silver uses `dropDuplicatesWithinWatermark(event_id)`.
- **Dashboard reads Delta directly** (delta-rs) instead of starting a second Spark JVM.
- **KRaft Kafka** (no ZooKeeper), with separate internal (`kafka:9092`) and host (`localhost:29092`) listeners.

## Known limitations / next steps

- Single-node Kafka and local-mode Spark; not a production topology.
- The dashboard loads the latest 20,000 rows into memory; a gold aggregate table would scale better.
- Next: a batch gold layer orchestrated by Airflow, schema registry, and deployment on a cloud service.

## Layout

```
src/            producer, event generator, Spark job, dashboard
docker/         one Dockerfile per service
tests/          unit tests for the event generator
.github/        CI: lint, tests, compose validation
```
