# One-shot test plan (run top to bottom, paste the output of anything that fails)

All commands are PowerShell, run from the project root with the virtual environment active.
Stop at the first FAIL and send me the output; later steps depend on earlier ones.

## 0. Get the code and start the stack

```powershell
git fetch origin
git checkout feature/full-build
git pull
pip install -r requirements.txt
docker compose up -d
docker compose ps                       # wait until kafka-1/2/3 and postgres are healthy
python scripts/create_topics.py         # fine if topics already exist
python scripts/migrate.py               # expect: Applied: ... or nothing (already up to date)
python scripts/verify_topics.py         # Checks failed: 0
```

## 1. Automated tests (real PostgreSQL, Kafka faked)

```powershell
python -m pytest -q
```
Expect: about 110 passed, 0 failed. If a number lower than 110 passed with skips, PostgreSQL was not reachable.

## 2. Front end and API alone (no Kafka, no Binance)

```powershell
python scripts/seed_demo_data.py --clear
$env:KAFKA_FEED = "0"
python scripts/run_api.py
```
Open http://127.0.0.1:8000 and check:

- [ ] 5 market cards with prices and a 1h change; clicking a card switches the charts
- [ ] Candlesticks with volume; hovering shows a tooltip; "Show as table" works
- [ ] VWAP and volatility charts; the Window selector changes them (10 s / 1 min / 5 min)
- [ ] Alert feed with LOW/MEDIUM/HIGH badges; the severity filter works
- [ ] Trade explorer; the symbol filter works
- [ ] Pipeline health shows Postgres counts (Kafka may show "unreachable" in this step only if you skipped `docker compose up`)
- [ ] Resize the window narrow: layout stacks to one column, nothing overflows
- [ ] http://127.0.0.1:8000/docs lists the endpoints; try `/api/trades?symbol=BTCUSDT&limit=5` and `/api/trades?symbol=DOGE` (expect 404)

Stop it with Ctrl+C, then `Remove-Item Env:KAFKA_FEED`.

## 3. CRYPTO-26: commit-after-processing

```powershell
python scripts/verify_offset_commits.py
```
Expect three blocks "-> as expected" and `RESULT: PASS` (about a minute).

## 4. The full live pipeline

Step 2 filled the tables with FAKE demo data. Clear it first so the dashboard shows only real trades:

```powershell
docker exec cryptopulse-postgres psql -U cryptopulse -d cryptopulse -c "truncate trades, metrics, alerts, ohlcv_1m"
python scripts/run_pipeline.py
```
Leave it running for 3 minutes, then in a second terminal:

```powershell
python scripts/lag_report.py            # every lag should be small (tens, not thousands)
python scripts/dlq_report.py            # normally empty
python scripts/monitor.py --every 5     # Ctrl+C after two refreshes; rows/s should be > 0
```
And in the browser at http://127.0.0.1:8000:

- [ ] header says "live"; prices on the cards flash green/red as trades arrive
- [ ] new rows appear at the top of Recent trades without refreshing
- [ ] candles gain a new bar every minute; 10 s metrics update
- [ ] Pipeline health: all groups show a lag number, trades/metrics/alerts rows increase
- [ ] Kafka UI (http://localhost:8080): `crypto.metrics` and `crypto.alerts` have messages

Database spot checks:

```powershell
docker exec cryptopulse-postgres psql -U cryptopulse -d cryptopulse -c "select symbol, count(*) from trades group by 1 order by 1"
docker exec cryptopulse-postgres psql -U cryptopulse -d cryptopulse -c "select symbol, window_seconds, count(*) from metrics group by 1,2 order by 1,2"
docker exec cryptopulse-postgres psql -U cryptopulse -d cryptopulse -c "select rule, severity, count(*) from alerts group by 1,2"
docker exec cryptopulse-postgres psql -U cryptopulse -d cryptopulse -c "select count(*) from ohlcv_1m"
```
Real alerts are rarer than in the demo data. If the alerts table is empty after 3 minutes, lower the thresholds for the test:
`$env:LARGE_TRADE_BTCUSDT = "5000"; $env:VELOCITY_PCT = "0.02"` before starting the pipeline.

Stop the pipeline with Ctrl+C in the first terminal. Every service should print its "stopped:" summary line.

## 5. Failure drills (stop the pipeline first; the producer must have run for a while so there is data)

```powershell
python scripts/chaos_test.py consumer   # RESULT: PASS  (missing 0, duplicated 0)
python scripts/chaos_test.py replay     # RESULT: PASS
python scripts/chaos_test.py broker     # RESULT: PASS  (restarts only kafka-3)
```

Offset replay (dry run first):

```powershell
python scripts/replay_offsets.py --group cryptopulse-sink-trades --topic crypto.raw.trades --to earliest
```
Expect a table of current vs new offsets and "DRY RUN". Add `--apply` (with the sink stopped) to really do it; start the sink and confirm the trades count in Postgres does not change.

## 6. Ticket checklist (what each step proves)

| Ticket | Proved by |
|---|---|
| 21 reconnect and graceful shutdown | `pytest` (mock server drops the connection); Ctrl+C in step 4 flushes and prints a summary |
| 26 manual commits | step 3 |
| 27 replay and offset reset | step 5 `replay_offsets.py` dry run + `chaos_test.py replay` |
| 28 lag and failure behaviour | `lag_report.py`, `chaos_test.py broker` |
| 29-31 windows, VWAP, returns, volatility | `pytest` (tests/test_windows.py), values in step 4 `metrics` table |
| 32 metrics to Kafka | Kafka UI `crypto.metrics`, step 4 |
| 33 window correctness and recovery | `pytest` `test_recovery_replay_reproduces_identical_metrics` and `test_crash_and_restart_gives_same_metrics_as_clean_run` |
| 34-38 alert rules, severity, cooldown, publishing | `pytest` (tests/test_alerts.py), step 4 alerts table, Kafka UI `crypto.alerts` |
| 39-42 migrations, sinks, commit after DB write | `pytest` (Postgres tests), `chaos_test.py consumer` |
| 43 one-minute candles | `ohlcv_1m` rows, candlestick chart |
| 44-47 API | step 2 and `/docs` |
| 48 live WebSockets | step 4: rows and alerts appear without refreshing |
| 49-53 dashboard | step 2 and step 4 checklists |
| 54-55 outage and crash drills | step 5 |
| 56 logging and DLQ diagnostics | `dlq_report.py`; `$env:LOG_FORMAT="json"` gives JSON logs |
| 57 tests and CI | `pytest`; the CI badge on GitHub after the push |
| 58 monitoring | `monitor.py`, Pipeline health panel |
| 59 docs and demo | README, docs/ARCHITECTURE.md, docs/DEMO.md |
