"""Database connection helpers for SQLite and PostgreSQL."""
from __future__ import annotations

from dataclasses import dataclass
from pathlib import Path
from typing import Any
from urllib.parse import urlparse

try:
    import psycopg
except ImportError:  # pragma: no cover
    psycopg = None  # type: ignore[assignment]

import sqlite3


@dataclass
class Conn:
    kind: str  # "sqlite" | "postgres"
    raw: Any
    path: Path | None = None

    def execute(self, sql: str, params: tuple[Any, ...] | list[Any] | None = None) -> Any:
        params = params or ()
        if self.kind == "sqlite":
            return self.raw.execute(sql, params)
        cur = self.raw.cursor()
        cur.execute(sql, params)
        return cur

    def executemany(self, sql: str, seq: list[tuple[Any, ...]]) -> None:
        if self.kind == "sqlite":
            self.raw.executemany(sql, seq)
            return
        with self.raw.cursor() as cur:
            cur.executemany(sql, seq)

    def executescript(self, script: str) -> None:
        if self.kind == "sqlite":
            self.raw.executescript(script)
            return
        with self.raw.cursor() as cur:
            cur.execute(script)

    def commit(self) -> None:
        self.raw.commit()

    def close(self) -> None:
        self.raw.close()

    def fetchall(self, sql: str, params: tuple[Any, ...] | list[Any] | None = None) -> list[tuple[Any, ...]]:
        cur = self.execute(sql, params)
        rows = cur.fetchall()
        return [tuple(r) for r in rows]

    def fetchone(self, sql: str, params: tuple[Any, ...] | list[Any] | None = None) -> tuple[Any, ...] | None:
        cur = self.execute(sql, params)
        row = cur.fetchone()
        return tuple(row) if row is not None else None


def parse_db_url(db_url: str) -> tuple[str, str]:
    """Return (kind, path_or_dsn)."""
    if db_url.startswith("sqlite:///"):
        return "sqlite", db_url[len("sqlite:///") :]
    if db_url.startswith("sqlite://"):
        return "sqlite", db_url[len("sqlite://") :]
    if db_url.startswith("postgresql://") or db_url.startswith("postgres://"):
        return "postgres", db_url
    # bare path treated as sqlite
    if "://" not in db_url:
        return "sqlite", db_url
    parsed = urlparse(db_url)
    raise ValueError(f"unsupported db url scheme: {parsed.scheme!r}")


def connect(db_url: str) -> Conn:
    kind, target = parse_db_url(db_url)
    if kind == "sqlite":
        path = Path(target)
        path.parent.mkdir(parents=True, exist_ok=True)
        conn = sqlite3.connect(str(path), timeout=30.0, isolation_level=None)
        conn.row_factory = sqlite3.Row
        return Conn(kind="sqlite", raw=conn, path=path)
    if psycopg is None:
        raise RuntimeError("psycopg is required for PostgreSQL URLs")
    raw = psycopg.connect(target, autocommit=True)
    return Conn(kind="postgres", raw=raw, path=None)
