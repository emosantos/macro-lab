"""Small parsing helpers shared by the ingestion adapters."""

from __future__ import annotations

from datetime import date, datetime

import requests

from macro_lab.config import HTTP
from macro_lab.http import is_numeric


def get_payload(session: requests.Session, url: str, timeout: int = HTTP.timeout_seconds) -> bytes:
    response = session.get(url, timeout=timeout)
    response.raise_for_status()
    return response.content


def to_float(value: object) -> float | None:
    if not is_numeric(value):
        return None
    return float(str(value).strip().replace(",", "."))


def to_int(value: object) -> int | None:
    number = to_float(value)
    return None if number is None else int(number)


def to_date(value: object, fmt: str = "%Y-%m-%d") -> date | None:
    if value is None:
        return None
    text = str(value).strip()
    if not text:
        return None
    try:
        return datetime.strptime(text, fmt).date()
    except ValueError:
        return None
