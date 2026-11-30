from __future__ import annotations

from datetime import date, timedelta

import pytest

from macro_lab.http import is_numeric
from macro_lab.sources import (
    COMEX_BULK_BASE_URL,
    FOCUS_ENDPOINTS,
    SGS_SERIES,
    SIDRA_SERIES,
    FocusEndpoint,
    SgsSeries,
    SidraSeries,
)
from macro_lab.verify import (
    CheckResult,
    _rows_from_comex,
    _rows_from_focus,
    _rows_from_sgs,
    _rows_from_sidra,
    run_checks,
    summarize,
)


def test_sgs_url_uses_explicit_window_under_ten_years():
    series = SgsSeries(1, "USD/BRL", "daily")
    url = series.url(end=date(2026, 11, 23))

    assert "dataInicial=23/11/2024" in url
    assert "dataFinal=23/11/2026" in url
    assert "ultimosN" not in url


def test_sgs_url_encodes_window_from_end_date():
    end = date(2026, 1, 1)
    start = end - timedelta(days=730)
    assert f"{start:%d/%m/%Y}" in SgsSeries(433, "IPCA", "monthly").url(end)


def test_sidra_url_escapes_localidade_brackets():
    url = SidraSeries(1737, 63, "IPCA", "%").url()
    assert "localidades=N1%5Ball%5D" in url
    assert "periodos/-12" in url
    assert "1737" in url and "63" in url
    assert "classificacao" not in url


def test_sidra_url_includes_classification_filter():
    series = SidraSeries(8888, 12606, "PIM", "index", classificacao=544, categoria=129314)
    url = series.url(periods="200301-202611")

    assert "periodos/200301-202611" in url
    assert "classificacao=544%5B129314%5D" in url


def test_sidra_period_range_formats_months():
    series = SidraSeries(8888, 12606, "PIM", "index", 544, 129314)
    assert series.period_range(date(2003, 1, 15), date(2026, 11, 23)) == "200301-202611"


def test_sidra_period_range_formats_quarters():
    series = SidraSeries(5932, 6561, "GDP", "%", 11255, 90707, frequency="quarterly")
    assert series.period_range(date(2003, 1, 15), date(2026, 11, 23)) == "200301-202604"


def test_focus_url_orders_by_publication_date():
    url = FocusEndpoint("ExpectativasMercadoAnuais", "annual").url(top=5)
    assert "$top=5" in url
    assert "ExpectativasMercadoAnuais" in url
    assert "orderby=Data" in url
    assert "$filter" not in url


def test_focus_url_can_filter_by_since():
    url = FocusEndpoint("ExpectativasMercadoAnuais", "annual").url(since=date(2003, 1, 1))
    assert "$filter=Data%20ge%20%272003-01-01%27" in url


def test_catalogue_identifiers_are_unique():
    assert len({s.code for s in SGS_SERIES}) == len(SGS_SERIES)
    assert len({(s.agregado, s.variavel) for s in SIDRA_SERIES}) == len(SIDRA_SERIES)
    assert len({e.endpoint for e in FOCUS_ENDPOINTS}) == len(FOCUS_ENDPOINTS)


def test_sidra_headline_series_all_have_classification_except_ipca():
    for series in SIDRA_SERIES:
        if series.agregado == 1737:
            assert series.classificacao is None
        else:
            assert series.classificacao is not None and series.categoria is not None


def test_sgs_validator_accepts_well_formed_rows():
    rows = _rows_from_sgs([{"data": "01/01/2024", "valor": "4.89"}])
    assert rows == [{"data": "01/01/2024", "valor": "4.89"}]


def test_sgs_validator_rejects_empty_payload():
    with pytest.raises(ValueError, match="non-empty"):
        _rows_from_sgs([])


def test_sgs_validator_rejects_missing_fields():
    with pytest.raises(ValueError, match="valor"):
        _rows_from_sgs([{"data": "01/01/2024"}])


def test_sgs_validator_rejects_placeholder_values():
    with pytest.raises(ValueError, match="no numeric"):
        _rows_from_sgs([{"data": "01/01/2024", "valor": ".."}])


def test_sidra_validator_flattens_series():
    payload = [
        {
            "resultados": [
                {
                    "classificacoes": [{"id": "544", "categoria": {"129314": "Indústria geral"}}],
                    "series": [
                        {
                            "localidade": {"id": "1", "nome": "Brasil"},
                            "serie": {"202601": "93.7", "202602": "92.3"},
                        }
                    ],
                }
            ]
        }
    ]
    rows = _rows_from_sidra(payload)
    assert [row["period"] for row in rows] == ["202601", "202602"]
    assert [row["value"] for row in rows] == ["93.7", "92.3"]
    assert rows[0]["localidade"]["id"] == "1"


def test_sidra_validator_rejects_empty_series():
    payload = [{"resultados": [{"series": [{"serie": {}}]}]}]
    with pytest.raises(ValueError, match="no series"):
        _rows_from_sidra(payload)


def test_sidra_validator_rejects_unpublished_placeholders():
    payload = [{"resultados": [{"series": [{"serie": {"202601": ".."}}]}]}]
    with pytest.raises(ValueError, match="no numeric"):
        _rows_from_sidra(payload)


def test_focus_validator_requires_median():
    payload = {"value": [{"Indicador": "IPCA", "Data": "2026-11-19"}]}
    with pytest.raises(ValueError, match="Mediana"):
        _rows_from_focus(payload)

    good = {"value": [{"Indicador": "IPCA", "Data": "2026-11-19", "Mediana": 4.5}]}
    assert _rows_from_focus(good) == good["value"]


def test_focus_validator_rejects_non_numeric_median():
    payload = {"value": [{"Indicador": "IPCA", "Data": "2026-11-19", "Mediana": None}]}
    with pytest.raises(ValueError, match="no numeric"):
        _rows_from_focus(payload)


def test_comex_validator_requires_success_flag():
    with pytest.raises(ValueError, match="success"):
        _rows_from_comex({"success": False})
    with pytest.raises(ValueError, match="data"):
        _rows_from_comex({"success": True, "data": {}})
    assert _rows_from_comex({"success": True, "data": {"updated": "2026-11-06"}})


def test_summarize_counts_each_status():
    results = [
        CheckResult("a", "ok", ""),
        CheckResult("b", "warn", ""),
        CheckResult("c", "fail", ""),
    ]
    assert summarize(results) == (1, 1, 1)


def test_run_checks_covers_catalogue(monkeypatch):
    class FakeSession:
        def get(self, url, **kwargs):
            raise AssertionError("network must not be used in this test")

    monkeypatch.setattr("macro_lab.verify._check_json", lambda *a, **k: CheckResult("x", "ok", ""))
    monkeypatch.setattr(
        "macro_lab.verify.check_comex_bulk", lambda *a, **k: CheckResult("bulk", "warn", "")
    )

    results = run_checks(FakeSession(), timeout=1)
    expected = len(SGS_SERIES) + len(FOCUS_ENDPOINTS) + len(SIDRA_SERIES) + 1 + 1
    assert len(results) == expected


def test_comex_bulk_base_is_documented_upstream():
    assert COMEX_BULK_BASE_URL.startswith("https://balanca.economia.gov.br")


@pytest.mark.parametrize("value", ["4.89", "4,89", 4.89, "0"])
def test_is_numeric_accepts_numbers(value):
    assert is_numeric(value)


@pytest.mark.parametrize("value", ["..", "...", "-", "", None, "abc", True, float("nan")])
def test_is_numeric_rejects_placeholders(value):
    assert not is_numeric(value)
