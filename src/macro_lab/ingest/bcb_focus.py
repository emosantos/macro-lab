"""BCB Focus ingestion: paginated OData, union schema across entity sets."""

from __future__ import annotations

import json
from datetime import date, datetime
from typing import Any, Iterator

import requests

from macro_lab.bronze import IngestBatch, payload_hash, utc_now
from macro_lab.ingest.common import get_payload, to_date, to_float, to_int
from macro_lab.sources import FOCUS_ENDPOINTS, FocusEndpoint

SOURCE = "bcb_focus"
TABLE = "focus_expectations"
PAGE_SIZE = 50_000


def parse_focus(
    rows: list[dict[str, Any]],
    endpoint: FocusEndpoint,
    digest: str,
    ingested_at: datetime,
    ingest_date: date,
) -> list[dict[str, Any]]:
    if not isinstance(rows, list):
        raise ValueError(f"Focus {endpoint.endpoint}: expected a list of rows")
    records = []
    for row in rows:
        records.append(
            {
                "endpoint": endpoint.endpoint,
                "indicator": row.get("Indicador"),
                "detail": row.get("IndicadorDetalhe"),
                "reference": row.get("DataReferencia"),
                "survey_date": to_date(row.get("Data")),
                "median": to_float(row.get("Mediana")),
                "mean": to_float(row.get("Media")),
                "std_dev": to_float(row.get("DesvioPadrao")),
                "min_value": to_float(row.get("Minimo")),
                "max_value": to_float(row.get("Maximo")),
                "respondents": to_int(row.get("numeroRespondentes")),
                "base_calculation": to_int(row.get("baseCalculo")),
                "meeting": row.get("Reuniao"),
                "smoothed": to_float(row.get("Suavizada")),
                "source": SOURCE,
                "payload_hash": digest,
                "ingested_at": ingested_at,
                "ingest_date": ingest_date,
            }
        )
    return records


def collect(session: requests.Session, since: date, until: date | None = None) -> Iterator[IngestBatch]:
    for endpoint in FOCUS_ENDPOINTS:
        skip = 0
        while True:
            url = endpoint.url(
                top=PAGE_SIZE,
                since=since,
                skip=skip or None,
                ascending=True,
            )
            payload = get_payload(session, url)
            digest = payload_hash(payload)
            ingested_at = utc_now()
            ingest_date = ingested_at.date()
            rows = json.loads(payload).get("value", [])
            if not rows:
                break
            records = parse_focus(rows, endpoint, digest, ingested_at, ingest_date)
            yield IngestBatch(
                source=SOURCE,
                table=TABLE,
                payload=payload,
                records=records,
                ingest_date=ingest_date,
            )
            if len(rows) < PAGE_SIZE:
                break
            skip += PAGE_SIZE
