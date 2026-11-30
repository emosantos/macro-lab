from __future__ import annotations

from macro_lab.config import SGS_PUBLICATION_LAGS, SIDRA_PUBLICATION_LAGS
from macro_lab.sources import SGS_SERIES, SIDRA_SERIES


def test_every_sgs_series_has_a_publication_lag():
    assert {series.code for series in SGS_SERIES} <= set(SGS_PUBLICATION_LAGS)


def test_every_sidra_series_has_a_publication_lag():
    assert {series.agregado for series in SIDRA_SERIES} <= set(
        SIDRA_PUBLICATION_LAGS
    )
