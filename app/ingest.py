"""Feed ingestion: stream CSV rows, validate, normalise, deduplicate, quarantine.

Usage:
    python -m app.ingest --orders data/orders.csv --events data/shipment_events.csv

Rows are read one at a time, so memory use does not grow with file size. A bad
row is quarantined with a reason and the batch carries on. Only a file-level
problem (unreadable file, missing column header) fails that feed.
"""

import argparse
import csv
import json
import sqlite3
import sys
from collections.abc import Callable, Iterator
from dataclasses import asdict, dataclass
from pathlib import Path

from app import store
from app.models import Order, ShipmentEvent
from app.store import Outcome
from app.timeutil import parse_timestamp

ORDER_COLUMNS = ("order_id", "status", "promised_dispatch")
EVENT_COLUMNS = ("event_id", "order_id", "event_type", "event_time")

# One commit per row is what makes SQLite bulk loads slow; commit in chunks instead.
COMMIT_EVERY = 5000

STATUS_ALIASES = {"canceled": "cancelled"}

ORDER_CONFLICT = (
    "conflicting duplicate order_id: content differs from the first-seen record, which is kept"
)
EVENT_CONFLICT = (
    "conflicting duplicate event_id: content differs from an earlier record; "
    "no version of this event is trusted"
)


class FeedError(Exception):
    """The feed as a whole cannot be read (as opposed to one bad row)."""


@dataclass(frozen=True)
class Rejected:
    reason: str


@dataclass
class FeedSummary:
    rows_read: int = 0
    inserted: int = 0
    duplicates_ignored: int = 0
    quarantined: int = 0  # includes conflicting rows
    conflicting: int = 0


def _clean(row: dict, columns: tuple[str, ...]) -> tuple[dict[str, str], list[str]]:
    """Trim the required fields and list what is wrong with the row's shape."""
    problems = []
    if None in row:
        problems.append("row has more columns than the header")
    values = {}
    for column in columns:
        raw = row.get(column)
        text = raw.strip() if isinstance(raw, str) else ""
        if not text:
            problems.append(f"missing {column}")
        elif "�" in text:
            problems.append(f"{column} contains undecodable bytes")
        values[column] = text
    return values, problems


def _timestamp(values: dict[str, str], column: str, problems: list[str]):
    if not values[column]:
        return None  # already reported as missing
    try:
        return parse_timestamp(values[column])
    except ValueError as exc:
        problems.append(f"invalid {column}: {exc}")
        return None


def parse_order_row(row: dict) -> Order | Rejected:
    values, problems = _clean(row, ORDER_COLUMNS)
    promised = _timestamp(values, "promised_dispatch", problems)
    if problems:
        return Rejected("; ".join(problems))
    status = values["status"].lower()
    return Order(
        order_id=values["order_id"],
        status=STATUS_ALIASES.get(status, status),
        promised_dispatch=promised,
    )


def parse_event_row(row: dict) -> ShipmentEvent | Rejected:
    values, problems = _clean(row, EVENT_COLUMNS)
    event_time = _timestamp(values, "event_time", problems)
    if problems:
        return Rejected("; ".join(problems))
    return ShipmentEvent(
        event_id=values["event_id"],
        order_id=values["order_id"],
        event_type=values["event_type"].lower(),
        event_time=event_time,
    )


def _read_rows(path: Path, required: tuple[str, ...]) -> Iterator[tuple[dict | None, str | None]]:
    """Yield (row, None) per CSV row, or (None, error) for a row the parser cannot read."""
    try:
        # errors="replace": one bad byte must not abort the batch; _clean rejects that row.
        handle = open(path, newline="", encoding="utf-8-sig", errors="replace")
    except OSError as exc:
        raise FeedError(f"cannot read {path}: {exc.strerror}") from exc
    with handle:
        reader = csv.DictReader(handle)
        try:
            header = reader.fieldnames
        except csv.Error as exc:
            raise FeedError(f"{path}: unreadable header: {exc}") from exc
        if header is None:
            raise FeedError(f"{path}: file is empty")
        reader.fieldnames = [(name or "").strip().lower() for name in header]
        missing = [column for column in required if column not in reader.fieldnames]
        if missing:
            raise FeedError(f"{path}: missing required column(s): {', '.join(missing)}")
        while True:
            try:
                yield next(reader), None
            except StopIteration:
                return
            except csv.Error as exc:
                yield None, f"unparseable CSV row at line {reader.line_num}: {exc}"


def _raw_record(row: dict) -> dict:
    """The row as read, JSON-safe (overflow columns arrive under a None key)."""
    return {("_extra" if key is None else key): value for key, value in row.items()}


def _ingest_feed(
    conn: sqlite3.Connection,
    path: Path,
    source: str,
    columns: tuple[str, ...],
    parse: Callable[[dict], Order | ShipmentEvent | Rejected],
    upsert: Callable[[sqlite3.Connection, object], Outcome],
    conflict_reason: str,
) -> FeedSummary:
    summary = FeedSummary()
    try:
        for row, error in _read_rows(path, columns):
            summary.rows_read += 1
            if error:
                store.add_quarantine(conn, source, {}, error)
                summary.quarantined += 1
            else:
                parsed = parse(row)
                if isinstance(parsed, Rejected):
                    store.add_quarantine(conn, source, _raw_record(row), parsed.reason)
                    summary.quarantined += 1
                else:
                    outcome = upsert(conn, parsed)
                    if outcome is Outcome.INSERTED:
                        summary.inserted += 1
                    elif outcome is Outcome.DUPLICATE:
                        summary.duplicates_ignored += 1
                    else:
                        store.add_quarantine(conn, source, _raw_record(row), conflict_reason)
                        summary.quarantined += 1
                        summary.conflicting += 1
            if summary.rows_read % COMMIT_EVERY == 0:
                conn.commit()
        conn.commit()
    except BaseException:
        # Earlier chunks stay committed; re-running the same file safely completes the rest.
        conn.rollback()
        raise
    return summary


def ingest_orders(conn: sqlite3.Connection, path: str | Path) -> FeedSummary:
    return _ingest_feed(
        conn, Path(path), "orders", ORDER_COLUMNS, parse_order_row, store.upsert_order, ORDER_CONFLICT
    )


def ingest_events(conn: sqlite3.Connection, path: str | Path) -> FeedSummary:
    return _ingest_feed(
        conn,
        Path(path),
        "shipment_events",
        EVENT_COLUMNS,
        parse_event_row,
        store.upsert_event,
        EVENT_CONFLICT,
    )


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(
        prog="python -m app.ingest",
        description="Ingest order and shipment-event feeds into the triage store.",
    )
    parser.add_argument("--orders", type=Path, help="orders CSV feed")
    parser.add_argument("--events", type=Path, help="shipment events CSV feed")
    parser.add_argument(
        "--db", type=Path, default=None, help="SQLite file (default: $TRIAGE_DB or triage.db)"
    )
    args = parser.parse_args(argv)
    if not args.orders and not args.events:
        parser.error("provide --orders and/or --events")

    try:
        conn = store.connect(args.db)
    except sqlite3.Error as exc:
        print(f"error: cannot open database: {exc}", file=sys.stderr)
        return 1

    feeds = [("orders", args.orders, ingest_orders), ("shipment_events", args.events, ingest_events)]
    report: dict = {"this_run": {}}
    failed = False
    try:
        # Feeds are independent (order/event matching happens at query time),
        # so a broken orders file does not block the events file.
        for name, path, ingest in feeds:
            if path is None:
                continue
            try:
                report["this_run"][name] = asdict(ingest(conn, path))
            except FeedError as exc:
                report["this_run"][name] = {"error": str(exc)}
                print(f"error: {exc}", file=sys.stderr)
                failed = True
        report["store_totals"] = store.totals(conn)
    except sqlite3.Error as exc:
        print(f"error: database failure: {exc}", file=sys.stderr)
        return 1
    finally:
        conn.close()

    print(json.dumps(report, indent=2))
    return 2 if failed else 0


if __name__ == "__main__":
    sys.exit(main())
