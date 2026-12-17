"""Verify PostgreSQL connectivity and that the schema matches sql/init_db.sql."""
import sys

import psycopg

from db_config import connection_kwargs

EXPECTED_COLUMNS = {
    "trades": ["symbol", "trade_id", "price", "quantity", "is_buyer_maker", "event_time",
               "trade_time", "kafka_partition", "kafka_offset", "ingested_at"],
    "metrics": ["symbol", "window_seconds", "window_end", "trade_count", "volume", "vwap",
                "return_pct", "volatility", "ingested_at"],
    "alerts": ["id", "alert_key", "symbol", "rule", "severity", "message", "details",
               "triggered_at", "ingested_at"],
    "ohlcv_1m": ["symbol", "bucket_start", "open", "high", "low", "close", "volume", "trade_count"],
}
EXPECTED_PKS = {
    "trades": ["symbol", "trade_id"],
    "metrics": ["symbol", "window_seconds", "window_end"],
    "alerts": ["id"],
    "ohlcv_1m": ["symbol", "bucket_start"],
}
VIEW = "v_latest_metrics"

results = []  # (check, ok, detail)


def record(check: str, ok: bool, detail: str) -> None:
    results.append((check, ok, detail))


def main() -> int:
    try:
        conn = psycopg.connect(**connection_kwargs())
    except psycopg.Error as exc:
        print(f"ERROR: cannot connect to PostgreSQL: {exc}")
        return 1

    try:
        kw = connection_kwargs()
        row = conn.execute("SELECT version(), current_database(), current_user").fetchone()
        record("connection", True, f"{kw['host']}:{kw['port']} db={row[1]} user={row[2]}")
        record("server version", True, row[0].split(",")[0])

        for table, expected in EXPECTED_COLUMNS.items():
            actual = [r[0] for r in conn.execute(
                "SELECT column_name FROM information_schema.columns "
                "WHERE table_schema = 'public' AND table_name = %s ORDER BY ordinal_position",
                (table,)).fetchall()]
            if not actual:
                record(f"table {table}", False, "table not found")
                continue
            missing = sorted(set(expected) - set(actual))
            extra = sorted(set(actual) - set(expected))
            record(f"table {table} columns", not missing and not extra,
                   f"{len(actual)} columns" + (f", missing {missing}" if missing else "")
                   + (f", unexpected {extra}" if extra else ""))

            pk = [r[0] for r in conn.execute(
                "SELECT kcu.column_name FROM information_schema.table_constraints tc "
                "JOIN information_schema.key_column_usage kcu "
                "  ON tc.constraint_name = kcu.constraint_name AND tc.table_schema = kcu.table_schema "
                "WHERE tc.table_schema = 'public' AND tc.table_name = %s "
                "  AND tc.constraint_type = 'PRIMARY KEY' ORDER BY kcu.ordinal_position",
                (table,)).fetchall()]
            record(f"table {table} primary key", pk == EXPECTED_PKS[table], f"actual {pk}")

        view_exists = conn.execute(
            "SELECT 1 FROM information_schema.views WHERE table_schema = 'public' AND table_name = %s",
            (VIEW,)).fetchone() is not None
        record(f"view {VIEW}", view_exists, "found" if view_exists else "not found")
        if view_exists:
            count = conn.execute(f"SELECT count(*) FROM {VIEW}").fetchone()[0]
            record(f"view {VIEW} queryable", True, f"{count} rows")

        # Idempotency check: a replayed trade must be ignored. Rolled back afterwards.
        insert = ("INSERT INTO trades (symbol, trade_id, price, quantity, is_buyer_maker, event_time, trade_time) "
                  "VALUES ('TESTUSDT', 1, 100.5, 0.01, false, now(), now()) "
                  "ON CONFLICT (symbol, trade_id) DO NOTHING")
        first = conn.execute(insert).rowcount
        second = conn.execute(insert).rowcount
        record("duplicate trade ignored", first == 1 and second == 0,
               f"first insert {first} row, replay {second} rows (rolled back)")
        conn.rollback()
    except psycopg.Error as exc:
        record("unexpected database error", False, str(exc))
    finally:
        conn.rollback()
        conn.close()

    failures = 0
    for check, ok, detail in results:
        failures += 0 if ok else 1
        print(f"[{'PASS' if ok else 'FAIL'}] {check:<32} {detail}")
    print(f"\nChecks failed: {failures}")
    return 1 if failures else 0


if __name__ == "__main__":
    sys.exit(main())