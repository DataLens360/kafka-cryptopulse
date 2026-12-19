"""Small database helper for the API: a connection pool and 'give me rows as dicts'."""
import psycopg
from psycopg.rows import dict_row
from psycopg_pool import ConnectionPool

from cryptopulse.db import connection_kwargs


class Database:
    def __init__(self, pool=None):
        if pool is None:
            kw = connection_kwargs()
            conninfo = " ".join(f"{k}={v}" for k, v in kw.items())
            pool = ConnectionPool(conninfo, min_size=1, max_size=5, open=False,
                                  kwargs={"row_factory": dict_row, "autocommit": True})
        self.pool = pool

    def open(self):
        self.pool.open()

    def close(self):
        self.pool.close()

    def rows(self, sql: str, params=None) -> list:
        with self.pool.connection(timeout=5) as conn:
            return conn.execute(sql, params).fetchall()

    def one(self, sql: str, params=None):
        with self.pool.connection(timeout=5) as conn:
            return conn.execute(sql, params).fetchone()

    def ping(self) -> bool:
        try:
            return self.one("SELECT 1 AS ok")["ok"] == 1
        except (psycopg.Error, Exception):
            return False
