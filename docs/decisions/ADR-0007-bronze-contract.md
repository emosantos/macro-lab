# ADR-0007 — Bronze contract: content-addressed payloads, append-only Delta

- **Status:** accepted (2026-11-24)
- **Phase:** 2

## Context

Rerunning an ingester must not duplicate rows, and debugging a parse requires
the exact bytes the API returned. Sources also change shape (Focus entity sets
differ; SIDRA needs classification filters), so parsed rows need a stable,
explicit schema.

## Decision

- **Raw payload archive:** every response is written to
  `data/bronze/_raw/<source>/<ingest_date>/<source>__<sha256-prefix>.json`.
  Same bytes produce the same filename, so archives are idempotent.
- **Parsed Delta tables:** `sgs_observations`, `focus_expectations`,
  `sidra_observations`, `comex_status`, partitioned by `ingest_date` and
  append-only.
- **Deduplication:** each batch carries `payload_hash`; a batch is skipped when
  that hash already exists in its table. No `MERGE`, no in-place corrections.
- **Explicit schemas** in `ingest/schemas.py`; all-null columns are typed rather
  than inferred.
- Parsing is pure and unit-tested; HTTP and Spark live at the edges.

## Consequences

- Reruns are safe and cheap to reason about: hash exists → skip.
- Corrections belong in Silver (dedupe, latest-vintage selection, as-of joins).
- Raw storage grows over time; acceptable at current volumes (Focus dominates:
  ~10–12 MB per 50k-row page).
- Focus is paginated at 50k rows because the OData service caps responses; page
  order is `Data asc`, but ties across page boundaries can duplicate rows, which
  Silver must deduplicate.

## Alternatives considered

- **Delta MERGE in Bronze:** mutates history and complicates replay; rejected.
- **Skip raw archive, keep only parsed rows:** smaller, but destroys provenance.
- **Schema inference:** broke on all-null columns (e.g., Focus `Reuniao`); rejected.
