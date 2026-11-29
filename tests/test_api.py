"""REST endpoints, exercised through the real app with a temporary database."""

import json

import pytest
from fastapi.testclient import TestClient

from app.ingest import ingest_events, ingest_orders
from app.main import create_app

from .conftest import AS_OF, DATA, ROOT

SAMPLE_RESPONSE = ROOT / "sample_response.json"


@pytest.fixture
def client(db_path, sample_feeds):
    return TestClient(create_app(db_path))


def get_triage(client, as_of=AS_OF):
    return client.get("/api/triage", params={"as_of": as_of})


def test_triage_matches_the_checked_in_sample_response(client):
    response = get_triage(client)
    assert response.status_code == 200
    assert response.json() == json.loads(SAMPLE_RESPONSE.read_text(encoding="utf-8"))


def test_triage_response_shape(client):
    body = get_triage(client).json()
    assert list(body) == ["as_of", "counts", "action_queue", "data_quality"]
    assert body["as_of"] == "2026-11-28T04:30:00Z"
    assert body["counts"] == {"open": 11, "overdue": 5, "at_risk": 4, "on_track": 2}
    assert body["data_quality"] == {"quarantined_records": 10, "unmatched_events": 1}
    assert body["action_queue"][0] == {
        "order_id": "ORD101",
        "status": "processing",
        "promised_dispatch": "2026-11-28T02:30:00Z",
        "classification": "overdue",
    }
    # On-track orders are counted but never listed.
    assert {item["classification"] for item in body["action_queue"]} == {"overdue", "at_risk"}
    assert len(body["action_queue"]) == body["counts"]["overdue"] + body["counts"]["at_risk"]


def test_same_instant_in_another_offset_gives_the_same_response(client):
    assert get_triage(client, "2026-11-28T04:30:00Z").json() == get_triage(client).json()


def test_as_of_moves_the_result_not_the_clock(client):
    # ORD111 is dispatched at exactly 10:00 IST: open one second earlier, closed at 10:00.
    earlier = get_triage(client, "2026-11-28T09:59:59+05:30").json()
    assert "ORD111" in [item["order_id"] for item in earlier["action_queue"]]
    assert earlier["counts"]["open"] == 12
    # By 11:00 IST the two "future" dispatches (ORD103, ORD114) have happened.
    later = get_triage(client, "2026-11-28T11:00:00+05:30").json()
    assert later["counts"] == {"open": 9, "overdue": 5, "at_risk": 4, "on_track": 0}


def test_repeat_ingest_does_not_change_the_response(client, conn):
    before = get_triage(client).json()
    for _ in range(2):
        ingest_orders(conn, DATA / "orders.csv")
        ingest_events(conn, DATA / "shipment_events.csv")
    assert get_triage(client).json() == before


@pytest.mark.parametrize(
    "query",
    [
        "",  # as_of missing
        "?as_of=2026-11-28T10:00:00",  # no offset
        "?as_of=yesterday",
        "?as_of=2026-11-28T10:00:00+05:30",  # unencoded '+' arrives as a space
    ],
)
def test_invalid_as_of_is_rejected(client, query):
    assert client.get(f"/api/triage{query}").status_code == 422


def test_unencoded_plus_error_explains_the_fix(client):
    detail = client.get("/api/triage?as_of=2026-11-28T10:00:00+05:30").json()["detail"]
    assert "%2B" in detail


def test_empty_store_returns_an_empty_queue(db_path):
    body = get_triage(TestClient(create_app(db_path))).json()
    assert body["counts"] == {"open": 0, "overdue": 0, "at_risk": 0, "on_track": 0}
    assert body["action_queue"] == []


def test_quarantine_lists_rejected_rows_with_reasons(client):
    body = client.get("/api/quarantine").json()
    assert body["total"] == 10
    assert len(body["items"]) == 10
    assert body["items"][0] == {
        "source": "orders",
        "reason": "invalid promised_dispatch: not a valid ISO-8601 timestamp",
        "record": {"order_id": "ORD117", "status": "processing", "promised_dispatch": "not-a-timestamp"},
    }
    assert all(item["reason"] for item in body["items"])


def test_quarantine_filter_and_paging(client):
    events = client.get("/api/quarantine", params={"source": "shipment_events"}).json()
    assert events["total"] == 4
    assert {item["source"] for item in events["items"]} == {"shipment_events"}

    page = client.get("/api/quarantine", params={"limit": 3, "offset": 9}).json()
    assert page["total"] == 10
    assert len(page["items"]) == 1


@pytest.mark.parametrize("params", [{"source": "nope"}, {"limit": 0}, {"limit": 5000}, {"offset": -1}])
def test_quarantine_rejects_bad_parameters(client, params):
    assert client.get("/api/quarantine", params=params).status_code == 422


def test_store_failure_returns_503_without_details(tmp_path):
    client = TestClient(create_app(tmp_path))  # a directory is not a database
    response = get_triage(client)
    assert response.status_code == 503
    assert response.json() == {"detail": "triage store is unavailable"}
