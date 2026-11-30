"""Live verification of every catalogue entry.

This module is deliberately dependency-light: `requests` plus the standard
library. It answers one question before we build anything on top of the data:
"do these endpoints still return the shape we expect, today?"
"""

from __future__ import annotations

from dataclasses import dataclass
from datetime import date
from typing import Callable, Iterable

import requests

from macro_lab.http import build_session, is_numeric
from macro_lab.sources import (
    COMEX_API_BASE_URL,
    COMEX_BULK_BASE_URL,
    FOCUS_ENDPOINTS,
    SGS_SERIES,
    SIDRA_SERIES,
    FocusEndpoint,
    SgsSeries,
    SidraSeries,
)

Status = str


@dataclass(frozen=True)
class CheckResult:
    name: str
    status: Status
    detail: str

    @property
    def failed(self) -> bool:
        return self.status == "fail"


def _rows_from_sgs(payload: object) -> list[dict]:
    if not isinstance(payload, list) or not payload:
        raise ValueError("expected a non-empty JSON list")
    rows = []
    for item in payload:
        if not isinstance(item, dict) or "data" not in item or "valor" not in item:
            raise ValueError("row is missing 'data' or 'valor'")
        rows.append(item)
    numeric = sum(1 for row in rows if is_numeric(row["valor"]))
    if numeric == 0:
        raise ValueError("no numeric values in payload")
    return rows


def _rows_from_sidra(payload: object) -> list[dict]:
    if not isinstance(payload, list) or not payload:
        raise ValueError("expected a non-empty JSON list")
    first = payload[0]
    resultados = first.get("resultados") if isinstance(first, dict) else None
    if not resultados:
        raise ValueError("response has no 'resultados'")
    rows = []
    for resultado in resultados:
        categorias = resultado.get("classificacoes") or []
        for series in resultado.get("series") or []:
            for period, value in (series.get("serie") or {}).items():
                rows.append(
                    {
                        "period": period,
                        "value": value,
                        "categories": categorias,
                        "localidade": series.get("localidade"),
                    }
                )
    if not rows:
        raise ValueError("response has no series values")
    numeric = sum(1 for row in rows if is_numeric(row["value"]))
    if numeric == 0:
        raise ValueError("no numeric values in payload (not yet published?)")
    return rows


def _rows_from_focus(payload: object) -> list[dict]:
    if not isinstance(payload, dict) or "value" not in payload:
        raise ValueError("expected an OData envelope with 'value'")
    value = payload["value"]
    if not isinstance(value, list) or not value:
        raise ValueError("OData 'value' is empty")
    required = {"Indicador", "Data", "Mediana"}
    if not required.issubset(value[0]):
        raise ValueError(f"Focus row is missing {sorted(required)}")
    numeric = sum(1 for row in value if is_numeric(row.get("Mediana")))
    if numeric == 0:
        raise ValueError("no numeric medians in payload")
    return value


def _rows_from_comex(payload: object) -> list[dict]:
    if not isinstance(payload, dict) or not payload.get("success"):
        raise ValueError("Comex API did not report success")
    data = payload.get("data")
    if not isinstance(data, dict) or not data:
        raise ValueError("Comex API returned no data block")
    return [data]


Validators = dict[str, Callable[[object], list[dict]]]


VALIDATORS: Validators = {
    "sgs": _rows_from_sgs,
    "sidra": _rows_from_sidra,
    "focus": _rows_from_focus,
    "comex_api": _rows_from_comex,
}


def _check_json(
    session: requests.Session,
    name: str,
    kind: str,
    url: str,
    timeout: int,
) -> CheckResult:
    try:
        response = session.get(url, timeout=timeout)
        response.raise_for_status()
        payload = response.json()
        rows = VALIDATORS[kind](payload)
    except Exception as exc:  # noqa: BLE001 - we report every failure as data
        return CheckResult(name=name, status="fail", detail=f"{type(exc).__name__}: {exc}")
    return CheckResult(name=name, status="ok", detail=f"{len(rows)} row(s) validated")


def check_sgs(session: requests.Session, series: SgsSeries, timeout: int) -> CheckResult:
    name = f"bcb_sgs:{series.code} {series.name} [{series.frequency}]"
    return _check_json(session, name, "sgs", series.url(date.today()), timeout)


def check_sidra(session: requests.Session, series: SidraSeries, timeout: int) -> CheckResult:
    name = f"ibge_sidra:{series.agregado}/{series.variavel} {series.name}"
    return _check_json(session, name, "sidra", series.url(), timeout)


def check_focus(session: requests.Session, endpoint: FocusEndpoint, timeout: int) -> CheckResult:
    name = f"bcb_focus:{endpoint.endpoint} {endpoint.name}"
    return _check_json(session, name, "focus", endpoint.url(), timeout)


def check_comex_api(session: requests.Session, timeout: int) -> CheckResult:
    name = "comex_api:general/dates/updated"
    url = f"{COMEX_API_BASE_URL}/general/dates/updated"
    return _check_json(session, name, "comex_api", url, timeout)


def check_comex_bulk(session: requests.Session, timeout: int) -> CheckResult:
    """Probe the bulk-CSV host; a TLS failure here is a known upstream issue."""
    name = "comex_bulk:tabelas/NCM.csv"
    url = f"{COMEX_BULK_BASE_URL}/tabelas/NCM.csv"
    try:
        response = session.get(url, timeout=timeout, stream=True)
        response.raise_for_status()
        chunk = next(response.iter_content(chunk_size=64), b"")
        response.close()
        if not chunk:
            raise ValueError("empty CSV payload")
    except requests.exceptions.SSLError as exc:
        return CheckResult(
            name=name,
            status="warn",
            detail=f"TLS rejected (upstream chain/expiry issue): {exc}",
        )
    except Exception as exc:  # noqa: BLE001
        return CheckResult(name=name, status="fail", detail=f"{type(exc).__name__}: {exc}")
    return CheckResult(name=name, status="ok", detail="CSV reachable")


def run_checks(
    session: requests.Session,
    timeout: int,
    include_bulk: bool = True,
) -> list[CheckResult]:
    results: list[CheckResult] = []
    for series in SGS_SERIES:
        results.append(check_sgs(session, series, timeout))
    for endpoint in FOCUS_ENDPOINTS:
        results.append(check_focus(session, endpoint, timeout))
    for series in SIDRA_SERIES:
        results.append(check_sidra(session, series, timeout))
    results.append(check_comex_api(session, timeout))
    if include_bulk:
        results.append(check_comex_bulk(session, timeout))
    return results


def summarize(results: Iterable[CheckResult]) -> tuple[int, int, int]:
    counts = {"ok": 0, "warn": 0, "fail": 0}
    for result in results:
        counts[result.status] = counts.get(result.status, 0) + 1
    return counts["ok"], counts["warn"], counts["fail"]
