# Architecture

```
Binance WebSocket (10 streams: trade + miniTicker x 5 symbols)
   |  binance_ws.frames()      reconnects with 1..60 s backoff
   v
parse_message() -> Trade | Ticker          bad frames -> crypto.dlq (stage parse/route)
   |  route(): key = symbol, explicit partition (BTC 0, ETH 1, SOL/BNB/XRP 2)
   v
Kafka: crypto.raw.trades / crypto.raw.tickers      acks=all, idempotent, RF 3, min ISR 2
   |                         |                          |
   v                         v                          v
run_metrics.py          run_alerts.py             run_sink.py trades  -> Postgres trades, ohlcv_1m
 event-time windows      large trade, velocity,
 VWAP/return/volatility  (+ metrics rules)
   v                         |
crypto.metrics ------------->|
   |                         v
   |                    crypto.alerts
   v                         v
run_sink.py metrics     run_sink.py alerts  -> Postgres metrics, alerts
                                   |
                                   v
                  FastAPI: REST + WebSockets (+ Kafka feed thread) + dashboard
```

## Guarantees and how each is achieved

| Guarantee | Mechanism |
|---|---|
| No data loss on a broker failure | RF 3, `min.insync.replicas=2`, `acks=all`; with 2 brokers down the producer fails loudly |
| No duplicates from producer retries | idempotent producer |
| Per-symbol ordering | one symbol -> one partition; one partition is ordered |
| No data loss on a consumer crash | commit offsets only AFTER the work (DB commit / Kafka flush) |
| No duplicate rows after a replay | idempotent writes: `ON CONFLICT` on natural keys (`symbol,trade_id`; `symbol,window,end`; `alert_key`) |
| Correct windows after a restart | the metrics processor commits the offset of the OLDEST trade still in an open window, so unfinished windows are rebuilt; the re-emitted metrics upsert onto the same key |
| One slow dashboard cannot hurt the pipeline | per-client bounded queues drop the oldest message |
| Bad input never stops the stream | validation + DLQ; unreadable records in consumers are counted and skipped, offset still advances |

## Event time

Windows use Binance's trade timestamp, not processing time. A window closes when the newest event time seen minus `WINDOW_LATENESS_SECONDS` (default 5) passes its end. Trades arriving for an already-closed window are counted as late and dropped (reported on shutdown).

Metrics per symbol and window: trade count, volume, VWAP = sum(p*q)/sum(q), return = (last-first)/first, volatility = sample standard deviation of trade-to-trade returns (percent).

## Alert rules

| Rule | Fires when | Severity |
|---|---|---|
| large_trade | trade value >= per-symbol USDT threshold | ratio to threshold: >=3x high, >=2x medium, else low |
| price_velocity | price moves >= `VELOCITY_PCT` within `VELOCITY_SECONDS` | same bands, ratio to the threshold |
| volume_spike | window volume >= 4x average of previous windows | same |
| volatility_breakout | window volatility >= 3x average of previous windows | same |

Cooldown: after an alert, the same (symbol, rule) is silent for `ALERT_COOLDOWN_SECONDS` of event time. `alert_key` is deterministic, so replays do not create duplicates.

## Ticket map

| Area | Tickets | Code |
|---|---|---|
| Ingestion | 18-22 | `binance_ws.py`, `parsers.py`, `routing.py`, `publisher.py`, `dlq.py`, `scripts/run_producer.py` |
| Consumers | 23-28 | `commit_loop.py`, `scripts/diagnostic_consumer.py`, `verify_ordering.py`, `consumer_group_demo.py`, `verify_offset_commits.py`, `replay_offsets.py`, `lag_report.py` |
| Metrics | 29-33 | `windows.py`, `metrics_app.py`, `scripts/run_metrics.py`, `tests/test_windows.py` |
| Alerts | 34-38 | `alerts.py`, `alerts_app.py`, `scripts/run_alerts.py` |
| PostgreSQL | 39-43 | `db.py`, `sql/migrations`, `sinks.py`, `scripts/run_sink.py`, `migrate.py` |
| API | 44-48 | `api/app.py`, `api/queries.py`, `api/hub.py`, `api/kafka_feed.py` |
| Dashboard | 49-53 | `dashboard/` |
| Reliability and ops | 54-59 | `chaos_test.py`, `logging_setup.py`, `dlq_report.py`, `.github/workflows/ci.yml`, `monitor.py`, docs |
