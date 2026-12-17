"""PostgreSQL connection settings, read from .env (CRYPTO-15)."""
import os

from dotenv import load_dotenv

load_dotenv()


def connection_kwargs() -> dict:
    return {
        "host": os.getenv("POSTGRES_HOST", "localhost"),
        "port": int(os.getenv("POSTGRES_PORT", "5433")),
        "dbname": os.getenv("POSTGRES_DB", "cryptopulse"),
        "user": os.getenv("POSTGRES_USER", "cryptopulse"),
        "password": os.getenv("POSTGRES_PASSWORD", "change_me"),
        "connect_timeout": 5,
    }