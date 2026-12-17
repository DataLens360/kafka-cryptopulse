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

## Project status

| Area | Status |
|---|---|
| Docker infrastructure (3 Kafka brokers, Kafka UI, PostgreSQL) | Done |
| Kafka topics, partitions, replication (CRYPTO-14) | Done |
| PostgreSQL schema and connectivity (CRYPTO-15) | Done |
| Producer durability (CRYPTO-17) | Done |
| Environment settings and documentation (CRYPTO-16) | In progress |
| Binance ingestion, consumers, metrics, alerts, sinks, API | Planned |
| Dashboard, CI/CD, hardening | Planned (phase 2) |

## Repository layout

```
docker-compose.yml     Kafka cluster, Kafka UI, PostgreSQL
.env.example           Settings template (copy to .env)
requirements.txt       Python dependencies
sql/init_db.sql        PostgreSQL schema
scripts/               Setup and verification scripts
src/cryptopulse/       Application code
articles/              Write-ups for each step
```