# ADR-0005 — Comex trade source: MDIC API primary, bulk host monitored

- **Status:** accepted (2026-11-23)
- **Phase:** 1

## Context

The owner selected Comex Stat bulk CSVs as the trade source. During Phase 1
verification, the bulk host `balanca.economia.gov.br` presented an **expired TLS
certificate** (`*.economia.gov.br`, notAfter 2026-10-03; verification ran
2026-11-23). The official MDIC Comex API host
`api-comexstat.mdic.gov.br` presents a valid chain and returns the same
statistical domain.

## Decision

- Use the **MDIC Comex API** as the authoritative ingestion path.
- Keep the bulk-CSV host in the catalogue as a *warning-only* probe so we notice
  when its certificate is renewed.
- Never disable TLS verification silently; if bulk downloads become necessary
  before renewal, document an explicit, scoped exception in a new ADR.

## Consequences

- Phase 2 ingesters target the API; bulk CSV remains a future option for full
  historical backfills.
- `make verify` reports `warn` (not failure) for the bulk host.
- Trade coverage must be validated against known totals before the scenario
  engine relies on it.

## Alternatives considered

- **`verify=False` on the bulk host:** rejected; hides real trust problems and
  is a bad portfolio habit.
- **Add the upstream CA manually:** still fails because the leaf certificate
  itself is expired.
- **Drop Comex entirely:** rejected; trade shocks are central to Phase 5.
