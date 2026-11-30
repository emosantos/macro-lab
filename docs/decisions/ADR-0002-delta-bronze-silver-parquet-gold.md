# ADR-0002 — Delta for Bronze/Silver, Parquet for Gold

- **Status:** accepted (2026-11-23)
- **Phase:** 1

## Context

Bronze and Silver need safe reruns, schema enforcement, and the ability to read
a prior state when debugging. Gold is consumed by DuckDB marts and a dashboard,
where plain columnar files are sufficient and cheaper to scan.

## Decision

- **Bronze/Silver:** Delta Lake on the local filesystem (ACID writes, time
  travel, merge support).
- **Gold:** overwrite Parquet datasets partitioned by period.
- Bronze keeps the original raw payload alongside parsed columns.

## Consequences

- Reruns and corrections are safe at Bronze/Silver; Gold is reproducible from
  Silver and can be rebuilt freely.
- Delta requires matching `pyspark`/`delta-spark` versions (pinned in
  `pyproject.toml`) and Java 21 locally.
- No S3 configuration needed; paths stay portable if storage changes later.

## Alternatives considered

- **Parquet everywhere:** simpler, but loses transactional reruns and time travel
  where they matter most.
- **Delta everywhere:** consistent, but needless overhead for dashboard marts.
