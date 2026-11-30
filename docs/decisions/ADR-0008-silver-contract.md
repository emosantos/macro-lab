# ADR-0008 — Silver contract: dedupe to a current view, document timing

- **Status:** accepted (2026-11-25)
- **Phase:** 3

## Context

Bronze is append-only and intentionally contains overlapping windows (DAG
lookbacks, reruns, the 2003 backfill). Downstream models need one row per
observation, typed dates, and an explicit notion of when the value was knowable.
Bronze also mixes two kinds of duplication: repeated identical observations
across payloads, and genuine revisions where a later payload changes a value.

## Decision

- Rebuild each Silver table with `overwrite` from Bronze; Silver is a derived
  **current view**, not an audit log. Time travel in Delta remains available if
  an older Silver version is needed.
- Deduplicate with a deterministic window: one row per natural key, ordered by
  `ingested_at DESC, payload_hash DESC`. This keeps the latest revision without
  requiring a merge key.
- Natural keys:
  - SGS: `series_code`, `ref_date`.
  - Focus: `endpoint`, `indicator`, `detail`, `reference`, `survey_date`,
    `meeting`, `base_calculation` (nulls are part of the key).
  - SIDRA: `agregado`, `variavel`, `classificacao_id`, `categoria_id`,
    `localidade_id`, `period`.
  - Comex status: `updated_date`.
- Add `reference_period_end` (month/quarter/day end) because releases refer to
  periods, while joins and backtests need dates.
- Add `available_at` per ADR-0006:
  - SGS/SIDRA: `reference_period_end + documented lag` from `config.py`.
  - Focus: `survey_date` (the API's publication timestamp); no extra lag.
  - Comex status: the ingestion date (the snapshot is only known when fetched).
- Keep `source_published_at` where the source truly provides it (Focus
  `survey_date`); otherwise null. Do not pretend historical point-in-time
  correctness before the project began.
- Fail the build if a mapped series has no lag or a SIDRA period cannot be
  parsed; silence here would create wrong `available_at` values.

## Consequences

- Silver is cheap to rebuild and safe to overwrite; Gold and marts depend only
  on Silver.
- Revisions are visible only as the latest value. As-of studies before 2026-11
  must use `available_at` and document its assumptions.
- Adding a new SGS/SIDRA series requires adding its lag, or the build fails
  loudly.

## Alternatives considered

- **MERGE/upsert into Silver:** preserves incremental state but complicates
  reproducibility and revision handling for a small local dataset; rejected.
- **Keep all Bronze rows in Silver:** forces every downstream query to dedupe;
  rejected.
- **Use `ingested_at` as `available_at`:** wrong for historical backtests (it
  reflects when *we* fetched, not when the value was published); rejected.
