# Five-minute demo

1. `docker compose up -d`, then show Kafka UI at http://localhost:8080 (3 brokers, 5 topics).
2. `python scripts/run_pipeline.py` and open http://127.0.0.1:8000. Cards flash as live trades arrive.
3. Point at the candles and the 10 s VWAP/volatility charts, the alert feed, and the Pipeline health panel (lag near zero).
4. Failure drill: `docker compose stop kafka-3`. Everything keeps running (2 of 3 brokers, min ISR 2). Start it again.
5. Crash drill: stop the pipeline with Ctrl+C, run `python scripts/chaos_test.py consumer`. Kafka and Postgres end with the same trades, zero missing, zero duplicated.
6. `python scripts/dlq_report.py` shows the rejected frames and why.

What to say: partition per symbol for ordering, commit-after-write for no loss, idempotent keys for no duplicates, event-time windows for correct metrics.
