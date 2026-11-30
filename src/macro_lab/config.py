"""Configuration for the Macro Lab project."""

from __future__ import annotations

from dataclasses import dataclass
from pathlib import Path

PROJECT_ROOT = Path(__file__).resolve().parents[2]
DATA_DIR = PROJECT_ROOT / "data"
BRONZE_DIR = DATA_DIR / "bronze"
SILVER_DIR = DATA_DIR / "silver"
GOLD_DIR = DATA_DIR / "gold"
MART_DB = GOLD_DIR / "macro_lab.duckdb"
SQL_MARTS_DIR = PROJECT_ROOT / "sql" / "marts"

USER_AGENT = "macro-lab/0.1 (local learning project; https://github.com/emosantos/macro-lab)"
HTTP_TIMEOUT_SECONDS = 30
HTTP_RETRIES = 3
SGS_WINDOW_DAYS = 730

# ADR-0006/0008: assumed publication lags (days after period end). These are
# explicit assumptions, not observed release dates.
SGS_PUBLICATION_LAGS: dict[int, int] = {
    1: 1,  # USD/BRL, daily
    433: 30,  # IPCA, monthly
    4189: 1,  # Selic target, monthly
    24364: 45,  # IBC-Br, monthly
}
SIDRA_PUBLICATION_LAGS: dict[int, int] = {
    1737: 30,  # IPCA monthly variation
    8880: 40,  # PMC volume
    8888: 45,  # PIM-PF
    5932: 60,  # GDP quarterly
}


@dataclass(frozen=True)
class HttpConfig:
    timeout_seconds: int = HTTP_TIMEOUT_SECONDS
    retries: int = HTTP_RETRIES
    user_agent: str = USER_AGENT


HTTP = HttpConfig()
