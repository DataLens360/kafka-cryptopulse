"""Apply pending database migrations (CRYPTO-39). Safe to run repeatedly."""
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "src"))

import psycopg  # noqa: E402

from cryptopulse.db import connect, migrate  # noqa: E402


def main() -> int:
    try:
        with connect() as conn:
            applied = migrate(conn)
    except psycopg.Error as exc:
        print(f"ERROR: {exc}")
        return 1
    print("Applied:", ", ".join(applied) if applied else "nothing (already up to date)")
    return 0


if __name__ == "__main__":
    sys.exit(main())
