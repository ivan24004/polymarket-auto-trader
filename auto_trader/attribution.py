"""Durable order_id -> strategy_id mapping used to attribute fills and cancels."""

from __future__ import annotations

import sqlite3
import time

from .types import InsertOrder, Side

_SCHEMA = """
CREATE TABLE IF NOT EXISTS orders (
    order_id    TEXT PRIMARY KEY,
    strategy_id TEXT NOT NULL,
    token_id    TEXT NOT NULL,
    side        TEXT NOT NULL,
    price       REAL NOT NULL,
    size        REAL NOT NULL,
    dry_run     INTEGER NOT NULL,
    status      TEXT NOT NULL DEFAULT 'open',
    created_at  REAL NOT NULL,
    updated_at  REAL NOT NULL
)
"""


class AttributionStore:
    def __init__(self, path: str = ":memory:") -> None:
        self._conn = sqlite3.connect(path, isolation_level=None)
        self._conn.execute("PRAGMA journal_mode=WAL")
        self._conn.execute(_SCHEMA)

    def record(self, order_id: str, order: InsertOrder, dry_run: bool) -> None:
        now = time.time()
        self._conn.execute(
            "INSERT OR REPLACE INTO orders "
            "(order_id, strategy_id, token_id, side, price, size, dry_run, status, created_at, updated_at) "
            "VALUES (?, ?, ?, ?, ?, ?, ?, 'open', ?, ?)",
            (
                order_id,
                order.strategy_id,
                order.token_id,
                Side(order.side).value,
                order.price,
                order.size,
                int(dry_run),
                now,
                now,
            ),
        )

    def strategy_for(self, order_id: str) -> str | None:
        row = self._conn.execute("SELECT strategy_id FROM orders WHERE order_id = ?", (order_id,)).fetchone()
        return row[0] if row else None

    def mark(self, order_id: str, status: str) -> None:
        self._conn.execute(
            "UPDATE orders SET status = ?, updated_at = ? WHERE order_id = ?",
            (status, time.time(), order_id),
        )

    def status_of(self, order_id: str) -> str | None:
        row = self._conn.execute("SELECT status FROM orders WHERE order_id = ?", (order_id,)).fetchone()
        return row[0] if row else None

    def close(self) -> None:
        self._conn.close()
