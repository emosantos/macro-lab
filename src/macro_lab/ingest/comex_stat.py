"""Comex Stat ingestion.

Phase 2 only records the monthly "last updated" snapshot. The bulk-CSV host has
an expired certificate (ADR-0005), and the flow-level API still needs discovery;
both are deferred to Phase 5 rather than guessed here.
"""

from __future__ import annotations

import json
from datetime import date, datetime
from typing import Any, Iterator

import requests

from macro_lab.bronze import IngestBatch, payload_hash, utc_now
from macro_lab.ingest.common import get_payload, to_date, to_int
from macro_lab.sources import COMEX_API_BASE_URL

SOURCE = "mdic_comex"
TABLE = "comex_status"


def parse_comex(
    payload: dict[str, Any],
    digest: str,
    ingested_at: datetime,
    ingest_date: date,
) -> list[dict[str, Any]]:
    if not payload.get("success"):
        raise ValueError("Comex API did not report success")
    data = payload.get("data") or {}
    return [
        {
            "updated_date": to_date(data.get("updated")),
            "year": to_int(data.get("year")),
            "month": to_int(data.get("monthNumber")),
            "source": SOURCE,
            "payload_hash": digest,
            "ingested_at": ingested_at,
            "ingest_date": ingest_date,
        }
    ]


def collect(session: requests.Session, since: date, until: date | None = None) -> Iterator[IngestBatch]:
    payload = get_payload(session, f"{COMEX_API_BASE_URL}/general/dates/updated")
    digest = payload_hash(payload)
    ingested_at = utc_now()
    ingest_date = ingested_at.date()
    records = parse_comex(json.loads(payload), digest, ingested_at, ingest_date)
    yield IngestBatch(
        source=SOURCE,
        table=TABLE,
        payload=payload,
        records=records,
        ingest_date=ingest_date,
    )
