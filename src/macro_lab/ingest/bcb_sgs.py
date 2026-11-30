"""BCB SGS ingestion: explicit date windows, chunked for daily series."""

from __future__ import annotations

import json
from datetime import date, datetime, timedelta
from typing import Any, Iterator

import requests

from macro_lab.bronze import IngestBatch, payload_hash, utc_now
from macro_lab.ingest.common import get_payload, to_date, to_float
from macro_lab.sources import SGS_SERIES, SgsSeries

SOURCE = "bcb_sgs"
TABLE = "sgs_observations"
DAILY_CHUNK_DAYS = 3_649  # stay below the SGS 10-year window limit


def _windows(series: SgsSeries, since: date, until: date) -> list[tuple[date, date]]:
    if series.frequency == "monthly":
        return [(since, until)]
    windows: list[tuple[date, date]] = []
    start = since
    while start <= until:
        end = min(start + timedelta(days=DAILY_CHUNK_DAYS), until)
        windows.append((start, end))
        start = end + timedelta(days=1)
    return windows


def parse_sgs(
    payload: list[dict[str, Any]],
    series: SgsSeries,
    digest: str,
    ingested_at: datetime,
    ingest_date: date,
) -> list[dict[str, Any]]:
    if not isinstance(payload, list):
        raise ValueError(f"SGS {series.code}: expected a JSON list")
    records = []
    for item in payload:
        records.append(
            {
                "series_code": series.code,
                "series_name": series.name,
                "frequency": series.frequency,
                "ref_date": to_date(item["data"], "%d/%m/%Y"),
                "value": to_float(item["valor"]),
                "source": SOURCE,
                "payload_hash": digest,
                "ingested_at": ingested_at,
                "ingest_date": ingest_date,
            }
        )
    return records


def collect(session: requests.Session, since: date, until: date | None = None) -> Iterator[IngestBatch]:
    until = until or date.today()
    for series in SGS_SERIES:
        for start, end in _windows(series, since, until):
            payload = get_payload(session, series.url_between(start, end))
            digest = payload_hash(payload)
            ingested_at = utc_now()
            ingest_date = ingested_at.date()
            records = parse_sgs(json.loads(payload), series, digest, ingested_at, ingest_date)
            yield IngestBatch(
                source=SOURCE,
                table=TABLE,
                payload=payload,
                records=records,
                ingest_date=ingest_date,
            )
