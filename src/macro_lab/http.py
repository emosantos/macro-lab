"""Shared HTTP plumbing: retries, headers, and local numeric parsing."""

from __future__ import annotations

import requests
from requests.adapters import HTTPAdapter
from urllib3.util.retry import Retry

from macro_lab.config import HTTP

_PLACEHOLDERS = {"", "..", "...", "-", "nan", "null", "none"}


def build_session() -> requests.Session:
    session = requests.Session()
    session.headers.update({"User-Agent": HTTP.user_agent, "Accept": "application/json"})
    retry = Retry(
        total=HTTP.retries,
        backoff_factor=0.5,
        status_forcelist=(429, 500, 502, 503, 504),
        allowed_methods=("GET",),
    )
    adapter = HTTPAdapter(max_retries=retry)
    session.mount("https://", adapter)
    return session


def is_numeric(value: object) -> bool:
    """True when a source value can be parsed as a float.

    APIs quietly return placeholders like ``".."`` for periods that are not yet
    published; treating those as data is how validation scripts lie to you.
    """
    if isinstance(value, bool) or value is None:
        return False
    text = str(value).strip().replace(",", ".")
    if text.lower() in _PLACEHOLDERS:
        return False
    try:
        float(text)
    except ValueError:
        return False
    return True
