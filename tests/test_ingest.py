"""Ingestion: validation, normalisation, deduplication, quarantine, repeatability."""

import json

import pytest

from app import store
from app.ingest import FeedError, ingest_orders, main

from .conftest import DATA, ist, queue_ids


def reasons(conn) -> list[str]:
    return [item["reason"] for item in store.list_quarantine(conn)[1]]


def test_malformed_rows_do_not_block_valid_records(load, conn, triage_at):
    orders, _ = load(
        orders=[
            f"ORD1,processing,{ist('09:00')}",
            "ORD2,processing,not-a-timestamp",
            "ORD3,processing",  # short row
            f",processing,{ist('09:10')}",  # no order_id
            f"ORD4,processing,{ist('09:30')},surplus",  # too many columns
            f"ORD5,processing,{ist('09:40')}",
        ]
    )
    assert (orders.rows_read, orders.inserted, orders.quarantined) == (6, 2, 4)
    assert queue_ids(triage_at()) == ["ORD1", "ORD5"]
    assert reasons(conn) == [
        "invalid promised_dispatch: not a valid ISO-8601 timestamp",
        "missing promised_dispatch",
        "missing order_id",
        "row has more columns than the header",
    ]


def test_timestamp_without_offset_is_quarantined_not_guessed(load, conn, triage_at):
    load(
        orders=[f"ORD1,processing,{ist('09:00')}", "ORD2,processing,2026-11-28T09:00:00"],
        events=["EVT1,ORD1,dispatched,2026-11-28T08:00:00"],
    )
    # The dispatch evidence was rejected, so ORD1 stays in the queue.
    assert queue_ids(triage_at()) == ["ORD1"]
    assert reasons(conn) == [
        "invalid promised_dispatch: timestamp has no timezone offset",
        "invalid event_time: timestamp has no timezone offset",
    ]


def test_offsets_are_normalised_before_comparison(load, triage_at):
    load(
        orders=["ORD1,processing,2026-11-28T03:30:00+00:00", f"ORD2,processing,{ist('09:00')}"],
        events=["EVT1,ORD2,dispatched,2026-11-27T22:00:00-05:00"],  # = 08:30 IST
    )
    result = triage_at()
    assert queue_ids(result) == ["ORD1"]  # 03:30 UTC = 09:00 IST, overdue at 10:00 IST
    assert result.counts.open == 1


def test_identical_duplicate_event_is_ignored(load, conn):
    _, events = load(
        orders=[f"ORD1,processing,{ist('09:00')}"],
        events=[
            f"EVT1,ORD1,dispatched,{ist('08:30')}",
            f"EVT1,ORD1,dispatched,{ist('08:30')}",
            "EVT1, ORD1 ,Dispatched,2026-11-28T03:00:00Z",  # same instant, other spelling
        ],
    )
    assert (events.inserted, events.duplicates_ignored, events.quarantined) == (1, 2, 0)
    assert store.totals(conn)["shipment_events"] == 1
    assert reasons(conn) == []


def test_duplicate_dispatch_event_does_not_inflate_or_double_exclude(load, triage_at):
    load(
        orders=[f"ORD1,processing,{ist('09:00')}", f"ORD2,processing,{ist('09:00')}"],
        events=[
            f"EVT1,ORD1,dispatched,{ist('08:30')}",
            f"EVT1,ORD1,dispatched,{ist('08:30')}",  # same event delivered twice
            f"EVT2,ORD1,dispatched,{ist('08:45')}",  # second dispatch event, new ID
        ],
    )
    result = triage_at()
    assert result.counts.open == 1
    assert queue_ids(result) == ["ORD2"]


def test_future_dispatch_event_does_not_remove_the_order(load, triage_at):
    load(
        orders=[f"ORD1,processing,{ist('09:00')}"],
        events=[f"EVT1,ORD1,dispatched,{ist('10:30')}"],
    )
    assert queue_ids(triage_at(ist("10:00"))) == ["ORD1"]
    assert queue_ids(triage_at(ist("10:29:59"))) == ["ORD1"]
    assert queue_ids(triage_at(ist("10:30"))) == []  # at or before as_of


@pytest.mark.parametrize("first, second", [("08:30", "08:45"), ("08:45", "08:30")])
def test_conflicting_duplicate_event_is_not_trusted(load, conn, triage_at, first, second):
    _, events = load(
        orders=[f"ORD1,processing,{ist('09:00')}"],
        events=[f"EVT1,ORD1,dispatched,{ist(first)}", f"EVT1,ORD1,dispatched,{ist(second)}"],
    )
    assert (events.inserted, events.conflicting, events.quarantined) == (1, 1, 1)
    assert store.totals(conn)["conflicted_events"] == 1
    assert reasons(conn)[0].startswith("conflicting duplicate event_id")
    # Neither version counts as dispatch evidence, whichever arrived first.
    assert queue_ids(triage_at()) == ["ORD1"]


def test_conflict_arriving_in_a_later_batch_reopens_the_order(load, triage_at):
    load(
        orders=[f"ORD1,processing,{ist('09:00')}"],
        events=[f"EVT1,ORD1,dispatched,{ist('08:30')}"],
    )
    assert queue_ids(triage_at()) == []
    load(events=[f"EVT1,ORD2,dispatched,{ist('08:30')}"])  # same ID, different order
    assert queue_ids(triage_at()) == ["ORD1"]


def test_unknown_order_id_is_kept_but_never_counted(load, conn, triage_at):
    load(
        orders=[f"ORD1,processing,{ist('09:00')}"],
        events=[f"EVT1,ORD404,dispatched,{ist('08:30')}"],
    )
    result = triage_at()
    assert result.counts.open == 1  # no phantom order is created
    assert queue_ids(result) == ["ORD1"]
    assert store.totals(conn)["unmatched_events"] == 1
    assert reasons(conn) == []  # a valid row; not quarantined


def test_event_that_arrives_before_its_order_is_matched_later(load, conn, triage_at):
    load(events=[f"EVT1,ORD1,dispatched,{ist('08:30')}"])
    assert store.totals(conn)["unmatched_events"] == 1
    load(orders=[f"ORD1,processing,{ist('09:00')}", f"ORD2,processing,{ist('09:00')}"])
    assert store.totals(conn)["unmatched_events"] == 0
    assert queue_ids(triage_at()) == ["ORD2"]


def test_duplicate_orders(load, conn, triage_at):
    orders, _ = load(
        orders=[
            f"ORD1,processing,{ist('09:00')}",
            f"ORD1,processing,{ist('09:00')}",  # identical: ignored
            f"ORD1,processing,{ist('15:00')}",  # conflicting: first-seen version kept
        ]
    )
    assert (orders.inserted, orders.duplicates_ignored, orders.conflicting) == (1, 1, 1)
    result = triage_at()
    assert queue_ids(result) == ["ORD1"]
    assert result.counts.overdue == 1  # still the 09:00 promise
    assert reasons(conn)[0].startswith("conflicting duplicate order_id")


def test_cancelled_is_recognised_whatever_the_spelling(load, triage_at):
    load(
        orders=[
            f"ORD1, CANCELLED ,{ist('09:00')}",
            f"ORD2,Canceled,{ist('09:00')}",
            f"ORD3,processing,{ist('09:00')}",
        ]
    )
    assert queue_ids(triage_at()) == ["ORD3"]


def test_reprocessing_the_same_feeds_changes_nothing(conn, sample_feeds, triage_at):
    totals_before = store.totals(conn)
    result_before = triage_at()

    orders = ingest_orders(conn, DATA / "orders.csv")
    assert orders.inserted == 0

    assert main(["--orders", str(DATA / "orders.csv"), "--events", str(DATA / "shipment_events.csv"),
                 "--db", conn.execute("PRAGMA database_list").fetchone()["file"]]) == 0  # fmt: skip

    assert store.totals(conn) == totals_before
    result_after = triage_at()
    assert result_after.counts == result_before.counts
    assert result_after.action_queue == result_before.action_queue


def test_sample_feeds_produce_the_documented_result(conn, sample_feeds, triage_at):
    result = triage_at()
    counts = result.counts
    assert (counts.open, counts.overdue, counts.at_risk, counts.on_track) == (11, 5, 4, 2)
    assert queue_ids(result) == [
        "ORD101", "ORD102", "ORD116", "ORD113", "ORD103",  # overdue
        "ORD104", "ORD107", "ORD108", "ORD105",  # at risk
    ]  # fmt: skip
    assert store.totals(conn) == {
        "orders": 16,
        "shipment_events": 10,
        "conflicted_events": 1,
        "unmatched_events": 1,
        "quarantined_records": 10,
    }


def test_missing_column_header_fails_that_feed_only(tmp_path, db_path, capsys):
    bad_orders = tmp_path / "orders.csv"
    bad_orders.write_text("order_id,state,promised\nORD1,processing,x\n", encoding="utf-8")
    conn = store.connect(db_path)
    try:
        with pytest.raises(FeedError, match="missing required column"):
            ingest_orders(conn, bad_orders)
    finally:
        conn.close()

    exit_code = main(
        ["--orders", str(bad_orders), "--events", str(DATA / "shipment_events.csv"), "--db", str(db_path)]
    )
    report = json.loads(capsys.readouterr().out)
    assert exit_code == 2
    assert "error" in report["this_run"]["orders"]
    assert report["this_run"]["shipment_events"]["inserted"] == 10  # events still loaded


def test_cli_reports_run_and_store_totals(db_path, capsys):
    args = ["--orders", str(DATA / "orders.csv"), "--events", str(DATA / "shipment_events.csv"),
            "--db", str(db_path)]  # fmt: skip
    assert main(args) == 0
    first = json.loads(capsys.readouterr().out)
    assert main(args) == 0
    second = json.loads(capsys.readouterr().out)

    assert first["this_run"]["orders"]["inserted"] == 16
    assert second["this_run"]["orders"]["inserted"] == 0
    assert second["this_run"]["shipment_events"]["inserted"] == 0
    assert first["store_totals"] == second["store_totals"]
