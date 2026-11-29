"""REST API over the triage store.

Run with:
    uvicorn app.main:app

The API only reads. Feeds are loaded with `python -m app.ingest`.
"""

import logging
import sqlite3
from contextlib import closing
from pathlib import Path
from typing import Annotated, Any, Literal

from fastapi import APIRouter, FastAPI, HTTPException, Query, Request
from fastapi.responses import JSONResponse
from pydantic import BaseModel

from app import store
from app.timeutil import format_utc, parse_timestamp
from app.triage import triage

logger = logging.getLogger(__name__)

AS_OF_HELP = (
    "Use ISO-8601 with a UTC offset, e.g. 2026-11-28T04:30:00Z or "
    "2026-11-28T10:00:00%2B05:30 (a '+' in a URL must be encoded as %2B)."
)


class Counts(BaseModel):
    open: int
    overdue: int
    at_risk: int
    on_track: int


class QueueItem(BaseModel):
    order_id: str
    status: str
    promised_dispatch: str
    classification: Literal["overdue", "at_risk"]


class DataQuality(BaseModel):
    quarantined_records: int
    unmatched_events: int


class TriageResponse(BaseModel):
    as_of: str
    counts: Counts
    action_queue: list[QueueItem]
    data_quality: DataQuality


class QuarantineItem(BaseModel):
    source: str
    reason: str
    record: dict[str, Any]


class QuarantineResponse(BaseModel):
    total: int
    items: list[QuarantineItem]


def create_app(db_path: str | Path | None = None) -> FastAPI:
    """Build the app. db_path defaults to $TRIAGE_DB or triage.db; tests pass their own."""
    app = FastAPI(
        title="Fulfilment Exception Triage API",
        description="Which open orders are overdue or at risk of missing dispatch, at a given time.",
        version="1.0.0",
    )
    router = APIRouter(prefix="/api")

    @app.exception_handler(sqlite3.Error)
    async def store_unavailable(request: Request, exc: sqlite3.Error) -> JSONResponse:
        # Log the cause server-side; do not leak database details to the caller.
        logger.error("store failure on %s", request.url.path, exc_info=exc)
        return JSONResponse(status_code=503, content={"detail": "triage store is unavailable"})

    @router.get(
        "/triage",
        response_model=TriageResponse,
        summary="Action queue and counts at a fixed reference time",
    )
    def get_triage(
        as_of: Annotated[
            str,
            Query(
                description="Reference time. The server clock is never used. " + AS_OF_HELP,
                examples=["2026-11-28T04:30:00Z"],
            ),
        ],
    ) -> TriageResponse:
        try:
            moment = parse_timestamp(as_of)
        except ValueError as exc:
            raise HTTPException(status_code=422, detail=f"as_of: {exc}. {AS_OF_HELP}") from None

        with closing(store.connect(db_path)) as conn:
            conn.execute("BEGIN")  # one snapshot for both reads, even mid-ingest
            result = triage(store.order_states(conn), moment)
            quality = store.totals(conn)

        return TriageResponse(
            as_of=format_utc(result.as_of),
            counts=Counts(
                open=result.counts.open,
                overdue=result.counts.overdue,
                at_risk=result.counts.at_risk,
                on_track=result.counts.on_track,
            ),
            action_queue=[
                QueueItem(
                    order_id=order.order_id,
                    status=order.status,
                    promised_dispatch=format_utc(order.promised_dispatch),
                    classification=order.classification.value,
                )
                for order in result.action_queue
            ],
            data_quality=DataQuality(
                quarantined_records=quality["quarantined_records"],
                unmatched_events=quality["unmatched_events"],
            ),
        )

    @router.get(
        "/quarantine",
        response_model=QuarantineResponse,
        summary="Rows rejected during ingestion, with the reason",
    )
    def get_quarantine(
        source: Annotated[
            Literal["orders", "shipment_events"] | None, Query(description="Limit to one feed.")
        ] = None,
        limit: Annotated[int, Query(ge=1, le=1000)] = 100,
        offset: Annotated[int, Query(ge=0)] = 0,
    ) -> QuarantineResponse:
        with closing(store.connect(db_path)) as conn:
            total, items = store.list_quarantine(conn, source=source, limit=limit, offset=offset)
        return QuarantineResponse(total=total, items=[QuarantineItem(**item) for item in items])

    app.include_router(router)
    return app


app = create_app()
