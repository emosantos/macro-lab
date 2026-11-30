# ADR-0006 — Publication dates: snapshots now, documented lags for history

- **Status:** accepted (2026-11-24)
- **Phase:** 2

## Context

Avoiding look-ahead bias requires knowing when a value became public. Only BCB
Focus exposes a publication field (`Data`, the survey date). SGS and SIDRA
return the reference period but not when it was released, and historical release
calendars are not available through the APIs. Earlier project notes implied
"release_date first-class" for every source; that was inaccurate.

## Decision

- Store `ingested_at` on every Bronze row; these snapshots become real vintages
  from the project's first run onward.
- Store `source_published_at` only where the source provides it (Focus `Data`).
- For SGS/SIDRA, derive `available_at` in Silver as
  `reference_period_end + assumed_lag_days`, with explicit assumptions:
  IBC-Br 45 days, IPCA 30, Selic 1, USD/BRL 1, PIM-PF 45, PMC 40, GDP 60.
- Backtests must use `available_at`, never `reference_period` alone.
- Do not claim point-in-time correctness for periods before the project started;
  Focus is the only source with genuine as-of history.

## Consequences

- Historical backtests before 2026-11 rely on documented assumptions, not true
  vintages. This must be stated in model documentation.
- Focus enables genuine as-of experiments (expectation surprises, revisions).
- Assumed lags live in configuration and are easy to revise in Silver.

## Alternatives considered

- **Scrape release calendars:** high maintenance, still approximate; rejected.
- **Treat latest values as if known historically:** silently leaks future data;
  rejected.
- **Skip historical backtests:** safer, but removes the core nowcasting exercise.
