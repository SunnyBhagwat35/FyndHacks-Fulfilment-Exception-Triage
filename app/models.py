"""Validated, normalised records. All datetimes are timezone-aware UTC."""

from dataclasses import dataclass
from datetime import datetime


@dataclass(frozen=True)
class Order:
    order_id: str
    status: str  # trimmed, lower-cased
    promised_dispatch: datetime


@dataclass(frozen=True)
class ShipmentEvent:
    event_id: str
    order_id: str
    event_type: str  # trimmed, lower-cased
    event_time: datetime


@dataclass(frozen=True)
class OrderState:
    """An order plus the one fact triage needs from the events feed."""

    order_id: str
    status: str
    promised_dispatch: datetime
    first_dispatch_at: datetime | None  # earliest trusted dispatch event, if any
