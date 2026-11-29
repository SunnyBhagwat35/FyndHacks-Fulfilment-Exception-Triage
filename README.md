# Fulfilment Exception Triage API

An operations lead gets order and shipment-event feeds that contain duplicates, late arrivals and
invalid rows. This service ingests those feeds and answers one question at a caller-supplied
reference time: which open orders are already late, which are about to miss dispatch, and which
need no intervention.

- **Ingestion** is a Python command that streams CSV rows into SQLite, normalising timestamps to
  UTC, deduplicating, and quarantining bad rows with a reason.
- **Classification** is a pure function: no I/O and no clock. The caller supplies `as_of`.
- **Results** are served by a small read-only FastAPI app.

## Quick start

Requires **Python 3.11 or newer**.

```bash
python -m venv .venv
source .venv/bin/activate            # Windows: .venv\Scripts\activate
pip install -r requirements.txt

python -m app.ingest --orders data/orders.csv --events data/shipment_events.csv
uvicorn app.main:app
```

Then, in a second terminal:

```bash
curl "http://127.0.0.1:8000/api/triage?as_of=2026-11-28T10:00:00%2B05:30"
curl "http://127.0.0.1:8000/api/quarantine"
```

Run the tests with `pytest`.

With [uv](https://docs.astral.sh/uv/), the setup is `uv venv && uv pip install -r requirements.txt`.

## Ingest command

```bash
python -m app.ingest --orders data/orders.csv --events data/shipment_events.csv
```

| Option | Meaning |
|---|---|
| `--orders PATH` | Orders feed: `order_id,status,promised_dispatch` |
| `--events PATH` | Shipment events feed: `event_id,order_id,event_type,event_time` |
| `--db PATH` | SQLite file. Defaults to `$TRIAGE_DB`, then `triage.db` in the current directory |

Either feed can be given on its own, in any order and any number of times. The API reads the same
`TRIAGE_DB` setting. To start from an empty store, delete the database file.

The command prints what happened to the rows in this run and the totals now in the store:

```json
{
  "this_run": {
    "orders": { "rows_read": 23, "inserted": 16, "duplicates_ignored": 1, "quarantined": 6, "conflicting": 1 },
    "shipment_events": { "rows_read": 15, "inserted": 10, "duplicates_ignored": 1, "quarantined": 4, "conflicting": 1 }
  },
  "store_totals": {
    "orders": 16,
    "shipment_events": 10,
    "conflicted_events": 1,
    "unmatched_events": 1,
    "quarantined_records": 10
  }
}
```

Run it a second time and `inserted` is 0 for both feeds while `store_totals` is unchanged.

Exit codes: `0` success; `1` database error; `2` a feed could not be read at all (missing file or
missing column header) or the arguments were wrong. A feed that fails this way does not stop the
other feed from loading.

Rows are read one at a time and committed in chunks, so memory stays flat as files grow. On a
developer laptop a 550,000-row events file ingested in about 18 seconds using about 22 MB.

## API

Interactive documentation is served at `http://127.0.0.1:8000/docs`.

### `GET /api/triage`

| Parameter | Required | Meaning |
|---|---|---|
| `as_of` | yes | Reference time, ISO-8601 with a UTC offset. The server clock is never used |

A `+` in a URL means a space, so a positive offset must be written `%2B`, or let curl encode it:

```bash
curl "http://127.0.0.1:8000/api/triage?as_of=2026-11-28T10:00:00%2B05:30"
curl "http://127.0.0.1:8000/api/triage?as_of=2026-11-28T04:30:00Z"
curl -G "http://127.0.0.1:8000/api/triage" --data-urlencode "as_of=2026-11-28T10:00:00+05:30"
```

All three name the same instant and return a byte-identical response.

| Response field | Meaning |
|---|---|
| `as_of` | The reference time, in UTC |
| `counts.open` | Orders that are not cancelled and not dispatched at `as_of`. Always `overdue + at_risk + on_track` |
| `counts.overdue`, `counts.at_risk`, `counts.on_track` | Open orders in each class |
| `action_queue` | Overdue orders, then at-risk orders. On-track orders are counted but not listed |
| `data_quality` | How many rows were quarantined and how many events name an unknown order, so the reader knows the queue may be incomplete |

Errors: `422` if `as_of` is missing, unparseable or has no offset; `503` if the store cannot be read.

### `GET /api/quarantine`

Rows rejected during ingestion, in ingestion order, each with the reason and the row as received.

| Parameter | Default | Meaning |
|---|---|---|
| `source` | all | `orders` or `shipment_events` |
| `limit` | 100 | Page size, 1 to 1000 |
| `offset` | 0 | Rows to skip |

```json
{
  "total": 10,
  "items": [
    {
      "source": "orders",
      "reason": "invalid promised_dispatch: not a valid ISO-8601 timestamp",
      "record": { "order_id": "ORD117", "status": "processing", "promised_dispatch": "not-a-timestamp" }
    }
  ]
}
```

## Sample API response

`GET /api/triage?as_of=2026-11-28T10:00:00%2B05:30` after ingesting the two sample feeds. The same
content is checked in as [sample_response.json](sample_response.json), and a test fails if the API
output ever differs from it.

```json
{
  "as_of": "2026-11-28T04:30:00Z",
  "counts": {
    "open": 11,
    "overdue": 5,
    "at_risk": 4,
    "on_track": 2
  },
  "action_queue": [
    { "order_id": "ORD101", "status": "processing", "promised_dispatch": "2026-11-28T02:30:00Z", "classification": "overdue" },
    { "order_id": "ORD102", "status": "processing", "promised_dispatch": "2026-11-28T03:00:00Z", "classification": "overdue" },
    { "order_id": "ORD116", "status": "shipped", "promised_dispatch": "2026-11-28T04:10:00Z", "classification": "overdue" },
    { "order_id": "ORD113", "status": "processing", "promised_dispatch": "2026-11-28T04:15:00Z", "classification": "overdue" },
    { "order_id": "ORD103", "status": "processing", "promised_dispatch": "2026-11-28T04:29:59Z", "classification": "overdue" },
    { "order_id": "ORD104", "status": "processing", "promised_dispatch": "2026-11-28T04:30:00Z", "classification": "at_risk" },
    { "order_id": "ORD107", "status": "processing", "promised_dispatch": "2026-11-28T05:30:00Z", "classification": "at_risk" },
    { "order_id": "ORD108", "status": "processing", "promised_dispatch": "2026-11-28T05:30:00Z", "classification": "at_risk" },
    { "order_id": "ORD105", "status": "packed", "promised_dispatch": "2026-11-28T06:30:00Z", "classification": "at_risk" }
  ],
  "data_quality": {
    "quarantined_records": 10,
    "unmatched_events": 1
  }
}
```

## Classification rules

An order is **open** unless:

- its status is `cancelled`, or
- it has a trusted dispatch event with `event_time <= as_of`.

A dispatch event later than `as_of` does not close the order. Open orders are then classified by
promised dispatch time:

| Class | Condition |
|---|---|
| `overdue` | `promised_dispatch < as_of` |
| `at_risk` | `as_of <= promised_dispatch <= as_of + 2h` (both ends inclusive) |
| `on_track` | `promised_dispatch > as_of + 2h` |

The action queue lists overdue orders first, then at-risk orders. Within each group it is sorted by
promised dispatch time, earliest first, then by order ID. Times are compared as instants, never as
text, because timestamps with different offsets sort wrongly as strings.

## Data-quality decisions

One principle decides the unclear cases: **when the data is ambiguous, keep the order visible in the
queue.** A false alarm costs the operations lead a glance; a hidden late order costs a missed dispatch.

| Situation | What happens | Why |
|---|---|---|
| Row with a missing field, an unparseable timestamp, more columns than the header, or undecodable bytes | Quarantined with every reason that applies. The batch continues | One bad row must not block valid ones |
| Timestamp without a timezone offset | Quarantined | The instant is ambiguous; guessing UTC could silently move a deadline by hours |
| Timestamps with offsets | Converted to UTC on ingest and compared as instants. The API returns UTC | `10:00+05:30` and `04:30Z` are the same moment |
| Identical duplicate (`event_id` or `order_id`) | Ignored. Rows are compared after normalisation, so the same instant written with another offset is still identical | Feeds are re-delivered; a repeat is not new information |
| **Conflicting duplicate `event_id`** (same ID, different content) | No version is trusted. The stored event is flagged, the later version is quarantined, and neither counts as dispatch evidence | There is no way to tell which version is right. Picking one could remove a late order from the queue on contested evidence. The result is the same whichever version arrived first, and whether they arrived in one batch or two |
| Conflicting duplicate `order_id` | The first-seen version is kept; the later one is quarantined | Dropping both would hide the order from the queue |
| **Unknown order ID** on an event | The event is stored and reported in `unmatched_events`. It never creates an order and never changes a count | The order may simply not have arrived yet. Matching happens at query time, so if the order shows up in a later feed the event applies to it automatically |
| Order status says `shipped` but there is no dispatch event | The order stays open | Only a `cancelled` status or a trusted dispatch event closes an order; the events feed is the evidence of dispatch |
| Status and event type spelling | Trimmed and lower-cased; `canceled` is read as `cancelled`. IDs are trimmed but case-sensitive | ` CANCELLED ` plainly means cancelled; `ord1` and `ORD1` may be different orders |
| Event types other than `dispatched` | Stored, with no effect on classification | Only dispatch closes an order |
| Feed file missing, or a required column header missing | That feed fails with exit code 2; the other feed still loads | Without the header no row can be interpreted |

## Repeatability

Reprocessing the same feeds cannot inflate counts, because every write is keyed:

- orders by `order_id` and events by `event_id` (primary keys), each stored with a hash of its
  normalised content, so a repeat is recognised as identical and ignored;
- quarantined rows by a hash of feed, row and reason, so the same bad row is recorded once.

Classification takes `as_of` from the caller and reads no clock, and the queue has a total sort
order, so the same store and the same `as_of` always give the same response.

To see it: run the ingest command twice and compare `store_totals`, then call the triage endpoint
again and compare the response.

## Sample feeds

[data/orders.csv](data/orders.csv) and [data/shipment_events.csv](data/shipment_events.csv) are
built around `as_of = 2026-11-28T10:00:00+05:30`. Each row exists to exercise one case:

| Order | What the feeds contain | Result |
|---|---|---|
| ORD101 | Promised 08:00; only a `packed` event. The row appears twice, identically | Overdue |
| ORD102 | Promised 03:00 UTC (= 08:30 +05:30); its dispatch event has an unparseable time and is quarantined | Overdue |
| ORD103 | Promised 09:59:59; dispatched at 10:30, after `as_of` | Overdue |
| ORD104 | Promised exactly at `as_of`; its dispatch event has no offset and is quarantined | At risk |
| ORD105 | Promised exactly two hours after `as_of`; its dispatch row has no event ID and is quarantined | At risk |
| ORD106 | Promised 12:00:01; a second row with a different promise is quarantined as a conflict | On track |
| ORD107, ORD108 | The same instant written as `11:00+05:30` and `05:30Z`; ORD108 is first in the file | At risk, ordered by ID |
| ORD109, ORD115 | `cancelled` and ` CANCELLED ` | Excluded |
| ORD110 | Dispatched 08:30; the event is delivered twice, the second time in UTC | Excluded |
| ORD111 | Dispatched exactly at `as_of` | Excluded |
| ORD112 | Two dispatch events with different event IDs | Excluded |
| ORD113 | Its dispatch event ID appears twice with different times | Overdue |
| ORD114 | Promised 16:00; dispatched at 11:00, after `as_of` | On track |
| ORD116 | Status `shipped`, no dispatch event | Overdue |
| ORD117 to ORD120, and a row with no ID | Unparseable timestamp, no offset, missing status, short row, missing order ID | Quarantined |
| ORD999 | Named by an event but absent from the orders feed | Unmatched event |

## Tests

```bash
pytest
```

54 tests: the classification rules on the pure function, ingestion against small inline feeds and
the sample feeds, and the API through FastAPI's test client with a temporary database.

| Required by the brief | Test |
|---|---|
| Both time boundaries | `test_time_boundaries` |
| A duplicate dispatch event | `test_duplicate_dispatch_event_does_not_inflate_or_double_exclude`, `test_identical_duplicate_event_is_ignored` |
| A future dispatch event | `test_future_dispatch_event_does_not_remove_the_order`, `test_dispatch_excludes_only_at_or_before_as_of` |
| A malformed row must not block valid records | `test_malformed_rows_do_not_block_valid_records` |
| Reprocessing without inflating counts | `test_reprocessing_the_same_feeds_changes_nothing`, `test_cli_reports_run_and_store_totals`, `test_repeat_ingest_does_not_change_the_response` |
| Unknown order IDs | `test_unknown_order_id_is_kept_but_never_counted`, `test_event_that_arrives_before_its_order_is_matched_later` |
| Conflicting duplicate events | `test_conflicting_duplicate_event_is_not_trusted`, `test_conflict_arriving_in_a_later_batch_reopens_the_order` |

## Project layout

```
app/
  ingest.py      feed reader, validation, quarantine, and the ingest command
  store.py       SQLite schema and queries; deduplication lives here
  triage.py      classification rules (pure)
  main.py        FastAPI app
  models.py      record types
  timeutil.py    timestamp parsing and UTC formatting
data/            the two sample feeds
tests/           automated tests
sample_response.json
```

## Known limits

- **No authentication.** The API is read-only and uvicorn binds to localhost by default. The
  quarantine endpoint returns feed rows as received, so it would need access control before real
  customer data went through it.
- **Orders are insert-only.** The orders feed has no version or updated-at field, so a later row
  that changes an existing order (for example to `cancelled`) is quarantined as a conflict rather
  than applied.
- **Single machine.** SQLite is enough for feeds of this kind up to millions of rows; beyond that
  the same design moves to a server database with a bulk-load staging table.
