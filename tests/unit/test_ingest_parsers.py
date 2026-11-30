from __future__ import annotations

from datetime import date, datetime, timezone

from macro_lab.ingest.bcb_focus import parse_focus
from macro_lab.ingest.bcb_sgs import _windows, parse_sgs
from macro_lab.ingest.comex_stat import parse_comex
from macro_lab.ingest.ibge_sidra import parse_sidra
from macro_lab.sources import FocusEndpoint, SgsSeries, SidraSeries

INGESTED_AT = datetime(2026, 11, 23, 12, 0, tzinfo=timezone.utc)
INGEST_DATE = INGESTED_AT.date()
DIGEST = "abc123"


def test_parse_sgs_maps_types_and_metadata():
    series = SgsSeries(433, "IPCA", "monthly")
    payload = [
        {"data": "01/01/2024", "valor": "0.42"},
        {"data": "01/02/2024", "valor": ".."},
    ]

    records = parse_sgs(payload, series, DIGEST, INGESTED_AT, INGEST_DATE)

    assert records[0]["ref_date"] == date(2024, 1, 1)
    assert records[0]["value"] == 0.42
    assert records[1]["value"] is None
    assert records[0]["series_code"] == 433
    assert records[0]["frequency"] == "monthly"
    assert records[0]["payload_hash"] == DIGEST
    assert records[0]["ingest_date"] == INGEST_DATE


def test_parse_sgs_rejects_non_list():
    import pytest

    with pytest.raises(ValueError, match="JSON list"):
        parse_sgs({"data": []}, SgsSeries(1, "USD", "daily"), DIGEST, INGESTED_AT, INGEST_DATE)


def test_sgs_monthly_series_use_one_window():
    series = SgsSeries(24364, "IBC-Br", "monthly")
    windows = _windows(series, date(2003, 1, 1), date(2026, 11, 23))
    assert windows == [(date(2003, 1, 1), date(2026, 11, 23))]


def test_sgs_daily_series_are_chunked_below_ten_years():
    series = SgsSeries(1, "USD", "daily")
    windows = _windows(series, date(2003, 1, 1), date(2026, 11, 23))

    assert len(windows) == 3
    for start, end in windows:
        assert (end - start).days <= 3_649


def test_parse_focus_handles_union_fields():
    annual = FocusEndpoint("ExpectativasMercadoAnuais", "annual")
    payload = [
        {
            "Indicador": "IPCA",
            "IndicadorDetalhe": "IPCA",
            "Data": "2026-11-19",
            "DataReferencia": "2027",
            "Mediana": 4.5,
            "Media": 4.6,
            "DesvioPadrao": 0.3,
            "Minimo": 3.9,
            "Maximo": 5.2,
            "numeroRespondentes": 40,
            "baseCalculo": 0,
        }
    ]
    records = parse_focus(payload, annual, DIGEST, INGESTED_AT, INGEST_DATE)
    row = records[0]

    assert row["endpoint"] == "ExpectativasMercadoAnuais"
    assert row["survey_date"] == date(2026, 11, 19)
    assert row["median"] == 4.5
    assert row["respondents"] == 40
    assert row["meeting"] is None
    assert row["smoothed"] is None


def test_parse_focus_maps_selic_meeting_and_smoothed():
    selic = FocusEndpoint("ExpectativasMercadoSelic", "selic")
    payload = [{"Indicador": "Selic", "Data": "2026-11-19", "Reuniao": "R7/2028", "Mediana": 11.5}]
    row = parse_focus(payload, selic, DIGEST, INGESTED_AT, INGEST_DATE)[0]
    assert row["meeting"] == "R7/2028"
    assert row["reference"] is None

    inflation = FocusEndpoint("ExpectativasMercadoInflacao12Meses", "12m")
    payload = [{"Indicador": "IPCA", "Data": "2026-11-19", "Mediana": 4.2, "Suavizada": 4.1}]
    row = parse_focus(payload, inflation, DIGEST, INGESTED_AT, INGEST_DATE)[0]
    assert row["smoothed"] == 4.1


def test_parse_sidra_keeps_category_and_localidade():
    series = SidraSeries(
        8888, 12606, "PIM", "index", classificacao=544, categoria=129314
    )
    payload = [
        {
            "resultados": [
                {
                    "classificacoes": [
                        {"id": "544", "categoria": {"129314": "1 Indústria geral"}}
                    ],
                    "series": [
                        {
                            "localidade": {"id": "1", "nome": "Brasil"},
                            "serie": {"202401": "93.75", "202402": ".."},
                        }
                    ],
                }
            ]
        }
    ]
    records = parse_sidra(payload, series, DIGEST, INGESTED_AT, INGEST_DATE)

    assert records[0]["value"] == 93.75
    assert records[1]["value"] is None
    assert records[0]["classificacao_id"] == "544"
    assert records[0]["categoria_id"] == "129314"
    assert records[0]["categoria_nome"] == "1 Indústria geral"
    assert records[0]["localidade_nome"] == "Brasil"


def test_parse_comex_maps_snapshot():
    payload = {
        "success": True,
        "data": {"updated": "2026-11-06", "year": "2026", "monthNumber": "10"},
    }
    records = parse_comex(payload, DIGEST, INGESTED_AT, INGEST_DATE)
    assert len(records) == 1
    assert records[0]["updated_date"] == date(2026, 11, 6)
    assert records[0]["year"] == 2026
    assert records[0]["month"] == 10
    assert records[0]["source"] == "mdic_comex"


def test_parse_comex_rejects_failed_response():
    import pytest

    with pytest.raises(ValueError, match="success"):
        parse_comex({"success": False}, DIGEST, INGESTED_AT, INGEST_DATE)
