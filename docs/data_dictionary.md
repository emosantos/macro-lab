# Data Dictionary

> Living document. Phase 2 covers the external catalogue and Bronze tables;
> Silver/Gold columns are added in Phases 3–4.

## External sources

| Source | Identifier | Endpoint | Frequency | Notes |
|---|---|---|---|---|
| BCB SGS | 24364 IBC-Br | `api.bcb.gov.br/dados/serie/bcdata.sgs.24364/dados` | monthly | explicit date window required |
| BCB SGS | 433 IPCA | `.../bcdata.sgs.433/dados` | monthly | % change |
| BCB SGS | 4189 Selic target | `.../bcdata.sgs.4189/dados` | monthly | Copom target rate (% p.a.) |
| BCB SGS | 1 USD/BRL | `.../bcdata.sgs.1/dados` | daily | max 10-year window, chunked |
| BCB Focus | `ExpectativasMercadoAnuais` | `olinda.bcb.gov.br/.../ExpectativasMercadoAnuais` | weekly | annual horizons; `IndicadorDetalhe` |
| BCB Focus | `ExpectativasMercadoTrimestrais` | `.../ExpectativasMercadoTrimestrais` | weekly | quarterly horizons |
| BCB Focus | `ExpectativaMercadoMensais` | `.../ExpectativaMercadoMensais` | weekly | **singular** "Expectativa" |
| BCB Focus | `ExpectativasMercadoInflacao12Meses` | `.../ExpectativasMercadoInflacao12Meses` | weekly | has `Suavizada`, no reference |
| BCB Focus | `ExpectativasMercadoSelic` | `.../ExpectativasMercadoSelic` | weekly | `Reuniao` (Copom meeting) |
| IBGE SIDRA | 1737 / 63 | `.../agregados/1737/...` | monthly | IPCA monthly variation; no classification |
| IBGE SIDRA | 8888 / 12606 | `.../agregados/8888/...` | monthly | PIM-PF; `544[129314]` |
| IBGE SIDRA | 8880 / 7169 | `.../agregados/8880/...` | monthly | PMC volume; `11046[56734]` |
| IBGE SIDRA | 5932 / 6561 | `.../agregados/5932/...` | quarterly | GDP YoY; `11255[90707]`; periods are `YYYYQQ` |
| MDIC Comex | `/general/dates/updated` | `api-comexstat.mdic.gov.br` | monthly | status snapshot only in Phase 2 |
| Comex bulk | `tabelas/NCM.csv` | `balanca.economia.gov.br/balanca/bd` | static | probe only; expired TLS as of 2026-11-24 |

## Bronze tables

Raw payloads: `data/bronze/_raw/<source>/<ingest_date>/<source>__<hash>.json`.
Common columns on every Delta table: `source`, `payload_hash`, `ingested_at`
(UTC), `ingest_date` (partition).

### `sgs_observations`

| Column | Type | Meaning |
|---|---|---|
| series_code | int | SGS series id |
| series_name | string | catalogue label |
| frequency | string | daily/monthly (from catalogue) |
| ref_date | date | observation date/period start |
| value | double | parsed value; null for placeholders |

### `focus_expectations`

Union schema across the five Focus entity sets.

| Column | Type | Meaning |
|---|---|---|
| endpoint | string | OData entity set |
| indicator | string | e.g. IPCA, Selic, PIB |
| detail | string | `IndicadorDetalhe` (annual only) |
| reference | string | `DataReferencia` (absent for 12m/Selic) |
| survey_date | date | `Data` — true publication date |
| median / mean | double | central expectation |
| std_dev | double | dispersion across respondents |
| min_value / max_value | double | respondent range |
| respondents | int | number of respondents |
| base_calculation | int | BCB `baseCalculo` flag |
| meeting | string | Copom meeting (Selic only) |
| smoothed | double | `Suavizada` (12-month only) |

Caveats: OData caps a response at 100k rows, so ingestion pages at 50k with
`Data asc`; ties at page boundaries may duplicate rows until Silver dedupes.

### `sidra_observations`

| Column | Type | Meaning |
|---|---|---|
| agregado / variavel | int | SIDRA table and variable ids |
| series_name / unit | string | catalogue label and unit |
| classificacao_id / categoria_id / categoria_nome | string | category filter metadata |
| localidade_id / localidade_nome | string | territory (N1 = Brazil) |
| period | string | `YYYYMM` monthly, `YYYYQQ` quarterly (`202504` = 2025 Q4) |
| value | double | null for `".."` placeholders |

### `comex_status`

| Column | Type | Meaning |
|---|---|---|
| updated_date | date | last update date reported by MDIC |
| year / month | int | latest reference year/month |

Flow-level Comex data is deferred to Phase 5 (ADR-0005).

Bronze currently contains overlapping ingest windows (e.g. a 45-day DAG overlap
and the 2003 backfill). This is intentional; Silver selects the latest
`ingested_at` per natural key and deduplicates.

## Silver tables (ADR-0008)

Silver is rebuilt with `overwrite` from Bronze: one row per natural key, latest
`ingested_at` wins (tie-break `payload_hash`). Common additions on every table:
`source_published_at` (only where genuine), `available_at` (ADR-0006), and
period-end dates where relevant.

### `sgs_observations`

Key: `series_code`, `ref_date`. Adds `reference_period_end` (month end, or the
day itself for daily series), `publication_lag_days`, `available_at`.

### `focus_expectations`

Key: `endpoint`, `indicator`, `detail`, `reference`, `survey_date`, `meeting`,
`base_calculation` (nulls participate in the key). Adds `reference_year`.
`base_calculation` is a real BCB dimension: 0 and 1 are different respondent
bases, so both are retained. `source_published_at = available_at = survey_date`.

### `sidra_observations`

Key: `agregado`, `variavel`, `classificacao_id`, `categoria_id`,
`localidade_id`, `period`. Adds `ref_date`, `reference_period_end`,
`publication_lag_days`, `available_at`. Frequency comes from the catalogue, not
the string length: `YYYYQQ` (`202504`) is quarterly.

### `comex_status`

Key: `updated_date`. `available_at` is the ingestion date (the snapshot is only
knowable when fetched); no `source_published_at`.

## Gold tables (ADR-0009)

| Table | Grain | Columns |
|---|---|---|
| `macro_monthly` | month | `ipca`, `ibc_br`, `selic`, `usd_brl_avg`, `pim`, `pmc`, `available_at` (max of components) |
| `macro_quarterly` | quarter | `gdp_yoy`, `available_at` |
| `focus_weekly` | week + expectation key | latest survey in the week; partitioned by `endpoint` |
| `comex_snapshot` | snapshot | current Comex update status |

`available_at` on `macro_monthly` is conservative: a row is only usable once all
its populated components are knowable.

## DuckDB marts

Built by `make marts` into `data/gold/macro_lab.duckdb`:

| Mart | Contents |
|---|---|
| `mart_macro_monthly` | Gold monthly panel + `month_end` |
| `mart_macro_quarterly` | Gold GDP + `quarter_end` |
| `mart_focus_latest` | latest published survey per expectation key |
| `mart_data_quality` | row counts and availability ranges |

`make marts` fails on duplicate month/Focus keys or null `available_at`.
