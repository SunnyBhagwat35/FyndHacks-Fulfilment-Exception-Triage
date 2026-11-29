"""SQLite persistence.

Every write is keyed (order_id, event_id, quarantine fingerprint), so ingesting
the same rows again is a no-op. Deduplication happens here, in the database,
rather than in an in-memory set, so it holds across files and across runs.
"""

import hashlib
import json
import os
import sqlite3
from collections.abc import Iterator
from enum import Enum
from pathlib import Path

from app.models import Order, OrderState, ShipmentEvent
from app.timeutil import from_db, to_db

SCHEMA = """
CREATE TABLE IF NOT EXISTS orders (
    order_id          TEXT PRIMARY KEY,
    status            TEXT NOT NULL,
    promised_dispatch TEXT NOT NULL,          -- UTC, fixed-width ISO-8601
    content_hash      TEXT NOT NULL
);

CREATE TABLE IF NOT EXISTS shipment_events (
    event_id     TEXT PRIMARY KEY,
    order_id     TEXT NOT NULL,               -- may not exist in orders (yet)
    event_type   TEXT NOT NULL,
    event_time   TEXT NOT NULL,               -- UTC, fixed-width ISO-8601
    content_hash TEXT NOT NULL,
    conflicted   INTEGER NOT NULL DEFAULT 0   -- 1 = same event_id seen with different content
);

-- Only trusted dispatch evidence; serves the "earliest valid dispatch per order" lookup.
CREATE INDEX IF NOT EXISTS idx_events_valid_dispatch
    ON shipment_events (order_id, event_time)
    WHERE event_type = 'dispatched' AND conflicted = 0;

CREATE TABLE IF NOT EXISTS quarantine (
    id          INTEGER PRIMARY KEY,
    fingerprint TEXT NOT NULL UNIQUE,         -- hash of source + record + reason
    source      TEXT NOT NULL,
    reason      TEXT NOT NULL,
    record      TEXT NOT NULL                 -- raw row as JSON
);
"""


class Outcome(str, Enum):
    INSERTED = "inserted"
    DUPLICATE = "duplicate"  # same key, same content
    CONFLICT = "conflict"  # same key, different content


def default_db_path() -> Path:
    return Path(os.environ.get("TRIAGE_DB", "triage.db"))


def connect(db_path: str | Path | None = None) -> sqlite3.Connection:
    """Open the database and make sure the schema exists. Raises sqlite3.Error."""
    conn = sqlite3.connect(str(db_path or default_db_path()))
    conn.row_factory = sqlite3.Row
    # WAL lets the API keep reading while an ingest run is writing.
    conn.execute("PRAGMA journal_mode = WAL")
    conn.executescript(SCHEMA)
    return conn


def _digest(*parts: str) -> str:
    return hashlib.sha256("\x1f".join(parts).encode("utf-8")).hexdigest()


def upsert_order(conn: sqlite3.Connection, order: Order) -> Outcome:
    """Insert an order. On a conflicting duplicate the first-seen version is kept."""
    promised = to_db(order.promised_dispatch)
    digest = _digest(order.status, promised)
    inserted = conn.execute(
        "INSERT INTO orders (order_id, status, promised_dispatch, content_hash) "
        "VALUES (?, ?, ?, ?) ON CONFLICT (order_id) DO NOTHING",
        (order.order_id, order.status, promised, digest),
    ).rowcount
    if inserted:
        return Outcome.INSERTED
    stored = conn.execute(
        "SELECT content_hash FROM orders WHERE order_id = ?", (order.order_id,)
    ).fetchone()
    return Outcome.DUPLICATE if stored["content_hash"] == digest else Outcome.CONFLICT


def upsert_event(conn: sqlite3.Connection, event: ShipmentEvent) -> Outcome:
    """Insert an event. On a conflicting duplicate the stored event is flagged,
    so no version of that event_id counts as dispatch evidence."""
    event_time = to_db(event.event_time)
    digest = _digest(event.order_id, event.event_type, event_time)
    inserted = conn.execute(
        "INSERT INTO shipment_events (event_id, order_id, event_type, event_time, content_hash) "
        "VALUES (?, ?, ?, ?, ?) ON CONFLICT (event_id) DO NOTHING",
        (event.event_id, event.order_id, event.event_type, event_time, digest),
    ).rowcount
    if inserted:
        return Outcome.INSERTED
    stored = conn.execute(
        "SELECT content_hash FROM shipment_events WHERE event_id = ?", (event.event_id,)
    ).fetchone()
    if stored["content_hash"] == digest:
        return Outcome.DUPLICATE
    conn.execute("UPDATE shipment_events SET conflicted = 1 WHERE event_id = ?", (event.event_id,))
    return Outcome.CONFLICT


def add_quarantine(conn: sqlite3.Connection, source: str, record: dict, reason: str) -> None:
    """Record a rejected row. The same row rejected for the same reason is stored once."""
    payload = json.dumps(record, sort_keys=True, ensure_ascii=False)
    conn.execute(
        "INSERT OR IGNORE INTO quarantine (fingerprint, source, reason, record) VALUES (?, ?, ?, ?)",
        (_digest(source, payload, reason), source, reason, payload),
    )


def order_states(conn: sqlite3.Connection) -> Iterator[OrderState]:
    """Stream every order with its earliest trusted dispatch time (None if none).

    "Trusted" means event_type is 'dispatched' and the event_id is not conflicted.
    Events for unknown order IDs never match an order here, so they cannot affect
    any count. The result does not depend on as_of; the time rules live in triage.
    """
    cursor = conn.execute(
        """
        SELECT o.order_id, o.status, o.promised_dispatch,
               (SELECT MIN(e.event_time) FROM shipment_events e
                 WHERE e.order_id = o.order_id
                   AND e.event_type = 'dispatched' AND e.conflicted = 0) AS first_dispatch_at
        FROM orders o
        """
    )
    for row in cursor:
        first_dispatch = row["first_dispatch_at"]
        yield OrderState(
            order_id=row["order_id"],
            status=row["status"],
            promised_dispatch=from_db(row["promised_dispatch"]),
            first_dispatch_at=from_db(first_dispatch) if first_dispatch else None,
        )


def list_quarantine(
    conn: sqlite3.Connection, source: str | None = None, limit: int = 100, offset: int = 0
) -> tuple[int, list[dict]]:
    """One page of quarantined records in ingestion order, plus the total matching count."""
    where, params = ("WHERE source = ?", [source]) if source else ("", [])
    total = conn.execute(f"SELECT COUNT(*) FROM quarantine {where}", params).fetchone()[0]
    rows = conn.execute(
        f"SELECT source, reason, record FROM quarantine {where} ORDER BY id LIMIT ? OFFSET ?",
        [*params, limit, offset],
    ).fetchall()
    items = [
        {"source": row["source"], "reason": row["reason"], "record": json.loads(row["record"])}
        for row in rows
    ]
    return total, items


def totals(conn: sqlite3.Connection) -> dict[str, int]:
    """Row counts for the whole store; identical before and after a repeat ingest."""
    row = conn.execute(
        """
        SELECT
            (SELECT COUNT(*) FROM orders)                                AS orders,
            (SELECT COUNT(*) FROM shipment_events)                       AS shipment_events,
            (SELECT COUNT(*) FROM shipment_events WHERE conflicted = 1)  AS conflicted_events,
            (SELECT COUNT(*) FROM shipment_events e
              WHERE NOT EXISTS (SELECT 1 FROM orders o WHERE o.order_id = e.order_id))
                                                                         AS unmatched_events,
            (SELECT COUNT(*) FROM quarantine)                            AS quarantined_records
        """
    ).fetchone()
    return dict(row)
