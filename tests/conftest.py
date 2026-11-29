import itertools
from pathlib import Path

import pytest

from app import store
from app.ingest import ingest_events, ingest_orders
from app.timeutil import parse_timestamp
from app.triage import triage

ROOT = Path(__file__).resolve().parent.parent
DATA = ROOT / "data"

# Reference time the sample feeds are designed around (= 2026-11-28T04:30:00Z).
AS_OF = "2026-11-28T10:00:00+05:30"

ORDERS_HEADER = "order_id,status,promised_dispatch"
EVENTS_HEADER = "event_id,order_id,event_type,event_time"


def ist(hhmm: str) -> str:
    """A time on the sample day, written with a +05:30 offset: ist("09:00")."""
    seconds = "" if hhmm.count(":") == 2 else ":00"
    return f"2026-11-28T{hhmm}{seconds}+05:30"


def queue_ids(result) -> list[str]:
    return [order.order_id for order in result.action_queue]


@pytest.fixture
def db_path(tmp_path):
    return tmp_path / "triage.db"


@pytest.fixture
def conn(db_path):
    connection = store.connect(db_path)
    yield connection
    connection.close()


@pytest.fixture
def load(conn, tmp_path):
    """Ingest raw CSV lines as a new batch: load(orders=[...], events=[...]).

    Returns (orders_summary, events_summary); a feed that was not given is None.
    """
    batch = itertools.count()

    def write(header: str, lines: list[str]) -> Path:
        path = tmp_path / f"feed_{next(batch)}.csv"
        path.write_text("\n".join([header, *lines]) + "\n", encoding="utf-8")
        return path

    def _load(orders: list[str] | None = None, events: list[str] | None = None):
        orders_summary = ingest_orders(conn, write(ORDERS_HEADER, orders)) if orders else None
        events_summary = ingest_events(conn, write(EVENTS_HEADER, events)) if events else None
        return orders_summary, events_summary

    return _load


@pytest.fixture
def triage_at(conn):
    """Run triage over the store: triage_at() or triage_at(ist("11:00"))."""

    def _triage(as_of: str = AS_OF):
        return triage(store.order_states(conn), parse_timestamp(as_of))

    return _triage


@pytest.fixture
def sample_feeds(conn):
    """The checked-in sample feeds, ingested once."""
    ingest_orders(conn, DATA / "orders.csv")
    ingest_events(conn, DATA / "shipment_events.csv")
