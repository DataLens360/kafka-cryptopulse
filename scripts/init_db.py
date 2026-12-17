"""Apply sql/init_db.sql to PostgreSQL. Safe to run repeatedly."""
import sys
from pathlib import Path

import psycopg

from db_config import connection_kwargs

SQL_FILE = Path(__file__).resolve().parent.parent / "sql" / "init_db.sql"


def main() -> int:
    sql = SQL_FILE.read_text(encoding="utf-8")
    try:
        with psycopg.connect(**connection_kwargs()) as conn:   # commits on success
            conn.execute(sql)
    except psycopg.Error as exc:
        print(f"ERROR: could not apply {SQL_FILE.name}: {exc}")
        return 1
    print(f"Applied {SQL_FILE.name} successfully.")
    return 0


if __name__ == "__main__":
    sys.exit(main())