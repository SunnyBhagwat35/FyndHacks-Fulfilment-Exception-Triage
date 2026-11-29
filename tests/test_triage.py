"""Classification rules on the pure function: no files, no database, no clock."""

import random
from datetime import datetime, timedelta, timezone

import pytest

from app.models import OrderState
from app.triage import classify, triage

from .conftest import queue_ids

AS_OF = datetime(2026, 11, 28, 4, 30, tzinfo=timezone.utc)
IST = timezone(timedelta(hours=5, minutes=30))


def order(order_id="ORD1", promised=AS_OF, status="processing", dispatched=None) -> OrderState:
    return OrderState(order_id, status, promised, dispatched)


@pytest.mark.parametrize(
    "offset, expected",
    [
        (timedelta(hours=-3), "overdue"),
        (timedelta(microseconds=-1), "overdue"),
        (timedelta(0), "at_risk"),  # lower boundary: promised exactly at as_of
        (timedelta(hours=1), "at_risk"),
        (timedelta(hours=2), "at_risk"),  # upper boundary: exactly two hours later
        (timedelta(hours=2, microseconds=1), "on_track"),
        (timedelta(hours=6), "on_track"),
    ],
)
def test_time_boundaries(offset, expected):
    assert classify(AS_OF + offset, AS_OF).value == expected


def test_cancelled_orders_are_excluded():
    result = triage([order(status="cancelled", promised=AS_OF - timedelta(hours=1))], AS_OF)
    assert result.counts.open == 0
    assert result.action_queue == []


@pytest.mark.parametrize(
    "dispatched_offset, still_open",
    [
        (timedelta(hours=-1), False),  # dispatched before as_of
        (timedelta(0), False),  # dispatched exactly at as_of
        (timedelta(microseconds=1), True),  # future dispatch does not count
        (timedelta(hours=1), True),
    ],
)
def test_dispatch_excludes_only_at_or_before_as_of(dispatched_offset, still_open):
    late = order(promised=AS_OF - timedelta(hours=1), dispatched=AS_OF + dispatched_offset)
    result = triage([late], AS_OF)
    assert result.counts.open == (1 if still_open else 0)
    assert queue_ids(result) == (["ORD1"] if still_open else [])


def test_future_dispatch_order_keeps_its_classification():
    orders = [
        order("ORD1", AS_OF - timedelta(minutes=1), dispatched=AS_OF + timedelta(minutes=30)),
        order("ORD2", AS_OF + timedelta(hours=5), dispatched=AS_OF + timedelta(hours=1)),
    ]
    result = triage(orders, AS_OF)
    assert (result.counts.overdue, result.counts.on_track) == (1, 1)
    assert queue_ids(result) == ["ORD1"]


def test_queue_is_overdue_first_then_at_risk_by_promised_time_then_order_id():
    orders = [
        order("ORD9", AS_OF + timedelta(minutes=30)),  # at risk
        order("ORD3", AS_OF + timedelta(minutes=10)),  # at risk, earlier
        order("ORD8", AS_OF - timedelta(minutes=5)),  # overdue, tie on time
        order("ORD2", AS_OF - timedelta(minutes=5)),  # overdue, tie on time
        order("ORD7", AS_OF - timedelta(hours=4)),  # overdue, earliest
        order("ORD1", AS_OF + timedelta(hours=9)),  # on track: counted, not queued
    ]
    result = triage(orders, AS_OF)
    assert queue_ids(result) == ["ORD7", "ORD2", "ORD8", "ORD3", "ORD9"]
    assert [o.classification.value for o in result.action_queue] == ["overdue"] * 3 + ["at_risk"] * 2


def test_sort_compares_instants_not_text():
    # As text "...03:00:00+00:00" sorts before "...08:00:00+05:30", but 08:00 IST is 02:30 UTC.
    orders = [
        order("ORD1", datetime(2026, 11, 28, 3, 0, tzinfo=timezone.utc)),
        order("ORD2", datetime(2026, 11, 28, 8, 0, tzinfo=IST)),
    ]
    assert queue_ids(triage(orders, AS_OF)) == ["ORD2", "ORD1"]


def test_open_count_is_the_sum_of_the_three_classes():
    orders = [
        order("ORD1", AS_OF - timedelta(hours=1)),
        order("ORD2", AS_OF + timedelta(hours=1)),
        order("ORD3", AS_OF + timedelta(hours=1)),
        order("ORD4", AS_OF + timedelta(hours=3)),
        order("ORD5", status="cancelled"),
        order("ORD6", dispatched=AS_OF - timedelta(hours=1)),
    ]
    counts = triage(orders, AS_OF).counts
    assert (counts.open, counts.overdue, counts.at_risk, counts.on_track) == (4, 1, 2, 1)
    assert counts.open == counts.overdue + counts.at_risk + counts.on_track


def test_as_of_offset_does_not_change_the_result():
    orders = [order("ORD1", AS_OF), order("ORD2", AS_OF + timedelta(hours=2))]
    in_utc = triage(orders, AS_OF)
    in_ist = triage(orders, AS_OF.astimezone(IST))
    assert in_utc.counts == in_ist.counts
    assert in_utc.action_queue == in_ist.action_queue


def test_result_does_not_depend_on_input_order():
    orders = [order(f"ORD{i:03d}", AS_OF + timedelta(minutes=17 * i - 300)) for i in range(40)]
    expected = triage(orders, AS_OF)
    shuffled = orders[:]
    random.Random(3).shuffle(shuffled)
    again = triage(shuffled, AS_OF)
    assert again.counts == expected.counts
    assert again.action_queue == expected.action_queue


def test_as_of_without_offset_is_rejected():
    with pytest.raises(ValueError, match="timezone offset"):
        triage([order()], datetime(2026, 11, 28, 10, 0))
