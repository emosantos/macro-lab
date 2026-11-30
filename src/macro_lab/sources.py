"""Source catalogue: every external endpoint the project depends on.

Keeping the catalogue in one place means the verification script and the
ingesters read the same identifiers. If a series code or table id changes,
there is exactly one file to edit.
"""

from __future__ import annotations

from dataclasses import dataclass
from datetime import date, timedelta
from typing import Literal
from urllib.parse import quote

from macro_lab.config import SGS_WINDOW_DAYS

SGS_BASE_URL = "https://api.bcb.gov.br/dados/serie/bcdata.sgs.{code}/dados"
FOCUS_BASE_URL = (
    "https://olinda.bcb.gov.br/olinda/servico/Expectativas/versao/v1/odata/{endpoint}"
)
SIDRA_BASE_URL = (
    "https://servicodados.ibge.gov.br/api/v3/agregados/{agregado}"
    "/periodos/{periods}/variaveis/{variavel}"
)
COMEX_API_BASE_URL = "https://api-comexstat.mdic.gov.br"
COMEX_BULK_BASE_URL = "https://balanca.economia.gov.br/balanca/bd"


def _ddmmyyyy(value: date) -> str:
    return value.strftime("%d/%m/%Y")


def _as_yyyymm(value: date) -> str:
    return value.strftime("%Y%m")


def _as_yyyyqq(value: date) -> str:
    quarter = (value.month - 1) // 3 + 1
    return f"{value.year}{quarter:02d}"


@dataclass(frozen=True)
class SgsSeries:
    code: int
    name: str
    frequency: Literal["daily", "monthly"]

    def url_between(self, start: date, end: date) -> str:
        params = (
            f"?formato=json&dataInicial={_ddmmyyyy(start)}"
            f"&dataFinal={_ddmmyyyy(end)}"
        )
        return SGS_BASE_URL.format(code=self.code) + params

    def url(self, end: date, window_days: int = SGS_WINDOW_DAYS) -> str:
        # The SGS API rejects daily-series windows wider than 10 years, so we
        # always ask for an explicit window instead of relying on `ultimosN`.
        return self.url_between(end - timedelta(days=window_days), end)


@dataclass(frozen=True)
class SidraSeries:
    agregado: int
    variavel: int
    name: str
    unit: str
    # Without a category filter SIDRA returns a placeholder row (".."), so the
    # headline series must name both the classification and its category.
    classificacao: int | None = None
    categoria: int | None = None
    frequency: Literal["monthly", "quarterly"] = "monthly"

    def url(self, periods: str = "-12") -> str:
        localidades = quote("N1[all]", safe="")
        url = SIDRA_BASE_URL.format(
            agregado=self.agregado, periods=periods, variavel=self.variavel
        )
        url += f"?localidades={localidades}"
        if self.classificacao is not None and self.categoria is not None:
            filter_value = quote(f"{self.classificacao}[{self.categoria}]", safe="")
            url += f"&classificacao={filter_value}"
        return url

    def period_range(self, since: date, until: date) -> str:
        if self.frequency == "quarterly":
            return f"{_as_yyyyqq(since)}-{_as_yyyyqq(until)}"
        return f"{_as_yyyymm(since)}-{_as_yyyymm(until)}"


@dataclass(frozen=True)
class FocusEndpoint:
    endpoint: str
    name: str

    def url(
        self,
        top: int | None = 2,
        since: date | None = None,
        skip: int | None = None,
        ascending: bool = False,
    ) -> str:
        order = "asc" if ascending else "desc"
        url = FOCUS_BASE_URL.format(endpoint=self.endpoint)
        url += f"?$format=json&$orderby=Data%20{order}"
        if top is not None:
            url += f"&$top={top}"
        if skip is not None:
            url += f"&$skip={skip}"
        if since is not None:
            # Focus exposes Data as an OData string, so the date needs quotes.
            url += f"&$filter=Data%20ge%20%27{since.isoformat()}%27"
        return url


SGS_SERIES: tuple[SgsSeries, ...] = (
    SgsSeries(24364, "IBC-Br (activity proxy)", "monthly"),
    SgsSeries(433, "IPCA (monthly inflation)", "monthly"),
    SgsSeries(4189, "Selic target rate (Copom decisions)", "monthly"),
    SgsSeries(1, "USD/BRL commercial rate", "daily"),
)

SIDRA_SERIES: tuple[SidraSeries, ...] = (
    SidraSeries(1737, 63, "IPCA monthly variation", "%"),
    SidraSeries(
        8888, 12606, "PIM-PF industrial production index", "index (2022=100)",
        classificacao=544, categoria=129314,
    ),
    SidraSeries(
        8880, 7169, "PMC retail volume index", "index (2022=100)",
        classificacao=11046, categoria=56734,
    ),
    SidraSeries(
        5932, 6561, "GDP quarterly year-over-year rate", "%",
        classificacao=11255, categoria=90707, frequency="quarterly",
    ),
)

FOCUS_ENDPOINTS: tuple[FocusEndpoint, ...] = (
    FocusEndpoint("ExpectativasMercadoAnuais", "Focus annual expectations"),
    FocusEndpoint("ExpectativasMercadoTrimestrais", "Focus quarterly expectations"),
    FocusEndpoint("ExpectativaMercadoMensais", "Focus monthly expectations"),
    FocusEndpoint("ExpectativasMercadoInflacao12Meses", "Focus 12-month inflation"),
    FocusEndpoint("ExpectativasMercadoSelic", "Focus Selic expectations"),
)
