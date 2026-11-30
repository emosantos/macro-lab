"""IBGE SIDRA ingestion: explicit period ranges and classification categories."""

from __future__ import annotations

import json
from datetime import date, datetime
from typing import Any, Iterator

import requests

from macro_lab.bronze import IngestBatch, payload_hash, utc_now
from macro_lab.ingest.common import get_payload, to_float
from macro_lab.sources import SIDRA_SERIES, SidraSeries

SOURCE = "ibge_sidra"
TABLE = "sidra_observations"


def parse_sidra(
    payload: list[dict[str, Any]],
    series: SidraSeries,
    digest: str,
    ingested_at: datetime,
    ingest_date: date,
) -> list[dict[str, Any]]:
    if not isinstance(payload, list):
        raise ValueError(f"SIDRA {series.agregado}: expected a JSON list")
    records = []
    for item in payload:
        for resultado in item.get("resultados", []):
            classifications = resultado.get("classificacoes") or []
            classificacao_id = categoria_id = categoria_nome = None
            if classifications:
                first = classifications[0]
                classificacao_id = str(first.get("id"))
                categoria = first.get("categoria") or {}
                if categoria:
                    key, value = next(iter(categoria.items()))
                    categoria_id, categoria_nome = str(key), value
            for series_obj in resultado.get("series", []):
                localidade = series_obj.get("localidade") or {}
                for period, value in (series_obj.get("serie") or {}).items():
                    records.append(
                        {
                            "agregado": series.agregado,
                            "variavel": series.variavel,
                            "series_name": series.name,
                            "unit": series.unit,
                            "classificacao_id": classificacao_id,
                            "categoria_id": categoria_id,
                            "categoria_nome": categoria_nome,
                            "localidade_id": str(localidade.get("id")) if localidade else None,
                            "localidade_nome": localidade.get("nome"),
                            "period": period,
                            "value": to_float(value),
                            "source": SOURCE,
                            "payload_hash": digest,
                            "ingested_at": ingested_at,
                            "ingest_date": ingest_date,
                        }
                    )
    return records


def collect(session: requests.Session, since: date, until: date | None = None) -> Iterator[IngestBatch]:
    until = until or date.today()
    for series in SIDRA_SERIES:
        url = series.url(periods=series.period_range(since, until))
        payload = get_payload(session, url)
        digest = payload_hash(payload)
        ingested_at = utc_now()
        ingest_date = ingested_at.date()
        records = parse_sidra(json.loads(payload), series, digest, ingested_at, ingest_date)
        yield IngestBatch(
            source=SOURCE,
            table=TABLE,
            payload=payload,
            records=records,
            ingest_date=ingest_date,
        )
