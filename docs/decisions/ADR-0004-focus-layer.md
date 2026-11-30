# ADR-0004 — Focus expectations as a first-class data layer

- **Status:** accepted (2026-11-23)
- **Phase:** 1 (design), 4 (implementation)

## Context

The BCB Focus survey (Olinda OData API) publishes weekly market expectations for
inflation, Selic, GDP, and the exchange rate at several horizons. The project's
learning goal includes macro/finance analysis, and the owner is preparing for a
BCB entrance exam, so expectations data is both analytically useful and
motivating.

## Decision

Treat Focus as a first-class layer, not a side input:

- ingest weekly vintages with `release_date` preserved;
- build gold marts with expectation curves (indicator × horizon × date), dispersion
  metrics, and revision momentum;
- expose features such as forecast surprise (realized − prior expectation) and
  disagreement (standard deviation / respondent counts);
- surface a dedicated Focus tab in the dashboard.

## Consequences

- Backtests must respect publication dates; Focus data is only usable after its
  release timestamp.
- Slightly larger scope than a pure nowcasting build; documented as intentional.
- Enables exam-relevant analyses (anchoring, forecast errors, Selic path).

## Alternatives considered

- **Focus as a later add-on:** rejected because retrofitting as-of semantics is
  more error-prone than designing for it now.
- **Skip Focus:** cheaper, but removes the strongest link to the owner's goals.
