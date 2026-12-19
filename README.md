# CryptoPulse Stream

A real-time cryptocurrency data engineering project. It collects live trades from Binance, streams them through Apache Kafka, computes market metrics, detects unusual activity, stores everything in PostgreSQL, and serves it through FastAPI and a live dashboard.

This is a learning project. I build it one Jira ticket at a time and write about each step.

## Architecture

```
Binance WebSocket
      |
Python producer
      |
Apache Kafka (3 brokers, KRaft mode)
      |-- crypto.raw.trades
      |-- crypto.raw.tickers
      |-- Metrics processor  -> crypto.metrics
      |-- Anomaly detector   -> crypto.alerts
      |-- crypto.dlq (dead letter queue)
      |
PostgreSQL sink consumers -> PostgreSQL 16
      |
FastAPI (REST + WebSocket)
      |
Live dashboard
```

Symbols: BTCUSDT, ETHUSDT, SOLUSDT, BNBUSDT, XRPUSDT.

## Stack

Python, Apache Kafka 3.9 (KRaft, no ZooKeeper), Kafka UI, PostgreSQL 16, Docker Compose, FastAPI, WebSockets.

The Kafka cluster is three native Apache Kafka nodes (`apache/kafka:3.9.0`). Each node acts as both broker and controller (combined mode), which is fine for local development. A production cluster would use dedicated controller nodes.

## Ports

| Service | Host address | Notes |
|---|---|---|
| Kafka broker 1, 2, 3 | `localhost:9092`, `localhost:9094`, `localhost:9096` | Used by the Python scripts |
| Kafka UI | http://localhost:8080 | Topics, partitions, ISR, messages |
| PostgreSQL | `localhost:5433` | Container port 5432 is published on host port 5433 |

## Prerequisites

- Docker Desktop (running)
- Python 3.10 or newer
- Git
- About 4 GB of free memory for Docker

## Setup

```powershell
git clone https://github.com/DataLens360/kafka-cryptopulse.git
cd kafka-cryptopulse

python -m venv .venv
.\.venv\Scripts\Activate.ps1
pip install -r requirements.txt

copy .env.example .env
```

`.env` holds your local settings and is git-ignored. Never commit it. The example file contains placeholder values only. Change `POSTGRES_PASSWORD` in `.env` before the first `docker compose up` if you want a different password.

## Start the infrastructure

```powershell
docker compose up -d
docker compose ps
```

Wait until `kafka-1`, `kafka-2`, `kafka-3` and `cryptopulse-postgres` show `healthy`. This usually takes one to two minutes. Brokers that have just started will refuse connections for a short time.

## Create and verify the Kafka topics and the database

```powershell
python scripts/create_topics.py
python scripts/verify_topics.py
python scripts/init_db.py
python scripts/verify_postgres.py
python scripts/check_config.py
```

Expected: `verify_topics.py` reports 5 topics, 13 partitions and 39 replicas with `Checks failed: 0`. `verify_postgres.py` and `check_config.py` also end with `Checks failed: 0`.

Topics:

| Topic | Partitions | Replication factor |
|---|---:|---:|
| crypto.raw.trades | 3 | 3 |
| crypto.raw.tickers | 3 | 3 |
| crypto.metrics | 3 | 3 |
| crypto.alerts | 3 | 3 |
| crypto.dlq | 1 | 3 |

All topics use `min.insync.replicas=2`, `cleanup.policy=delete` and 7-day retention.

To check producer durability (`acks=all`, idempotence, delivery callbacks), create a scratch topic and run `python scripts/verify_producer.py`. See the notes in the script.

## Clean start (wipes all Kafka and PostgreSQL data)

```powershell
docker compose down -v
docker compose up -d
```

Wait for `healthy`, then run the create and verify commands above again.

## Troubleshooting

- **`Connect ... failed` or `Broker transport failure`:** Docker Desktop is not running, or the brokers are still starting. Check `docker compose ps`.
- **`Brokers available: 2`:** one broker is not up yet. Wait, or run `docker compose up -d` again.
- **PostgreSQL authentication errors:** the password in `.env` must match the one the database volume was created with. For a fresh start use `docker compose down -v`.
- **`ModuleNotFoundError` when running a script:** run scripts from the project root as `python scripts/<name>.py` with the virtual environment active.

## Run the whole pipeline

```powershell
python scripts/run_pipeline.py          # producer, metrics, alerts, 3 sinks and the API; Ctrl+C stops all
```

Open http://127.0.0.1:8000 for the dashboard (market cards, candles, metrics, alerts, trade explorer, pipeline health). API docs are at http://127.0.0.1:8000/docs.

No Kafka or Binance needed to look at the front end:

```powershell
python scripts/migrate.py
python scripts/seed_demo_data.py --clear
$env:KAFKA_FEED = "0"; python scripts/run_api.py
```

Each service can also run on its own: `run_producer.py`, `run_metrics.py`, `run_alerts.py`, `run_sink.py trades|metrics|alerts`, `run_api.py`.

## Tools

| Script | Purpose |
|---|---|
| `lag_report.py [--watch 5]` | Consumer lag per group and partition |
| `replay_offsets.py` | Move a stopped group back to re-read data (dry run by default) |
| `dlq_report.py` | What failed, where and why, from the dead-letter queue |
| `monitor.py` | Throughput, lag and query timings in the terminal |
| `chaos_test.py broker\|consumer\|replay` | Failure drills with PASS/FAIL |
| `verify_offset_commits.py` | Proves commit-after-processing vs commit-before-processing |
| `diagnostic_consumer.py`, `verify_ordering.py`, `consumer_group_demo.py` | Learning and verification tools |

## Testing

`python -m pytest -q` runs every test. The database tests use the real PostgreSQL from `docker compose` and skip themselves if it is not running. Kafka is faked in unit tests; the full checklist for testing against the real cluster is in [docs/TESTING.md](docs/TESTING.md). How the pieces fit together is in [docs/ARCHITECTURE.md](docs/ARCHITECTURE.md), and a short demo script is in [docs/DEMO.md](docs/DEMO.md).

## Project status

Code for every ticket is written. Tickets are closed in Jira only after the checks in `docs/TESTING.md` pass against the real Kafka cluster.

## Repository layout

```
docker-compose.yml     Kafka cluster, Kafka UI, PostgreSQL
.env.example           Settings template (copy to .env)
requirements.txt       Python dependencies
sql/                   Schema (init_db.sql) and numbered migrations
scripts/               Services (run_*), tools and verification scripts
src/cryptopulse/       Application code (parsers, routing, windows, alerts, sinks, api/)
dashboard/             Static dashboard served by the API
tests/                 Unit and integration tests
docs/                  Architecture, testing checklist, demo script
articles/              Write-ups for each step
.github/workflows/     CI
```
