"""PostgreSQL connection and migration utilities (CRYPTO-39).

Migrations: sql/init_db.sql is migration 001; every sql/migrations/NNN_*.sql after it runs once,
in order, and is recorded in schema_migrations. Re-running is safe and does nothing.
"""
import os
from pathlib import Path

import psycopg
from dotenv import load_dotenv

load_dotenv()
ROOT = Path(__file__).resolve().parents[2]


def connection_kwargs() -> dict:
    return {
        "host": os.getenv("POSTGRES_HOST", "localhost"),
        "port": int(os.getenv("POSTGRES_PORT", "5433")),
        "dbname": os.getenv("POSTGRES_DB", "cryptopulse"),
        "user": os.getenv("POSTGRES_USER", "cryptopulse"),
        "password": os.getenv("POSTGRES_PASSWORD", "change_me"),
        "connect_timeout": 5,
    }


def connect(**overrides) -> psycopg.Connection:
    return psycopg.connect(**{**connection_kwargs(), **overrides})


def migration_files() -> list:
    files = [("001_init", ROOT / "sql" / "init_db.sql")]
    mdir = ROOT / "sql" / "migrations"
    if mdir.exists():
        files += [(p.stem, p) for p in sorted(mdir.glob("*.sql"))]
    return files


def migrate(conn) -> list:
    """Apply pending migrations. Returns the names applied this time."""
    conn.execute("CREATE TABLE IF NOT EXISTS schema_migrations ("
                 "name TEXT PRIMARY KEY, applied_at TIMESTAMPTZ NOT NULL DEFAULT now())")
    conn.commit()
    done = {r[0] for r in conn.execute("SELECT name FROM schema_migrations")}
    applied = []
    for name, path in migration_files():
        if name in done:
            continue
        with conn.transaction():
            conn.execute(path.read_text(encoding="utf-8"))
            conn.execute("INSERT INTO schema_migrations (name) VALUES (%s)", (name,))
        applied.append(name)
    return applied
