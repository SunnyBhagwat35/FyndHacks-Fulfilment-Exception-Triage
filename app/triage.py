"""Classification rules. Pure: no I/O and no clock; the caller supplies as_of.

An order is open unless it is cancelled or has a trusted dispatch event at or
before as_of. Open orders are classified by promised dispatch time:

    overdue    promised <  as_of
    at_risk    as_of <= promised <= as_of + 2h   (both ends inclusive)
    on_track   promised >  as_of + 2h

A dispatch event later than as_of does not close an order.
"""

from collections.abc import Iterable
from dataclasses import dataclass
from datetime import datetime, timedelta
from enum import Enum

from app.models import OrderState

AT_RISK_WINDOW = timedelta(hours=2)
CANCELLED = "cancelled"


class Classification(str, Enum):
    OVERDUE = "overdue"
    AT_RISK = "at_risk"
    ON_TRACK = "on_track"


# Only these appear in the action queue, in this order.
_QUEUE_RANK = {Classification.OVERDUE: 0, Classification.AT_RISK: 1}


@dataclass(frozen=True)
class TriagedOrder:
    order_id: str
    status: str
    promised_dispatch: datetime
    classification: Classification


@dataclass(frozen=True)
class Counts:
    open: int
    overdue: int
    at_risk: int
    on_track: int


@dataclass(frozen=True)
class TriageResult:
    as_of: datetime
    counts: Counts
    action_queue: list[TriagedOrder]


def is_open(order: OrderState, as_of: datetime) -> bool:
    if order.status == CANCELLED:
        return False
    dispatched = order.first_dispatch_at is not None and order.first_dispatch_at <= as_of
    return not dispatched


def classify(promised_dispatch: datetime, as_of: datetime) -> Classification:
    remaining = promised_dispatch - as_of
    if remaining < timedelta(0):
        return Classification.OVERDUE
    if remaining <= AT_RISK_WINDOW:
        return Classification.AT_RISK
    return Classification.ON_TRACK


def triage(orders: Iterable[OrderState], as_of: datetime) -> TriageResult:
    """Classify orders at as_of. Same orders and same as_of always give the same result.

    Orders are consumed as a stream; only the action queue is held in memory.
    Raises ValueError if as_of has no timezone offset.
    """
    if as_of.utcoffset() is None:
        raise ValueError("as_of must carry a timezone offset")

    tally = dict.fromkeys(Classification, 0)
    queue: list[TriagedOrder] = []
    for order in orders:
        if not is_open(order, as_of):
            continue
        classification = classify(order.promised_dispatch, as_of)
        tally[classification] += 1
        if classification in _QUEUE_RANK:
            queue.append(
                TriagedOrder(order.order_id, order.status, order.promised_dispatch, classification)
            )

    # Compared as datetimes, never as strings: mixed offsets sort wrongly as text.
    queue.sort(key=lambda o: (_QUEUE_RANK[o.classification], o.promised_dispatch, o.order_id))
    counts = Counts(
        open=sum(tally.values()),
        overdue=tally[Classification.OVERDUE],
        at_risk=tally[Classification.AT_RISK],
        on_track=tally[Classification.ON_TRACK],
    )
    return TriageResult(as_of=as_of, counts=counts, action_queue=queue)
