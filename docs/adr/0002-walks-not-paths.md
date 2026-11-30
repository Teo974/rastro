# ADR 0002 — Trace restless temporal walks, not paths

**Status:** accepted

## Context

MED 2.0 bounds the time money may wait in an account (`HopWindow`). Layering schemes reuse
mules: money can pass `A → B → A → C`. Computing *simple* restless temporal paths is NP-hard
(Casteigts et al., Algorithmica 2021).

## Decision

The tracking graph is the BFS closure of the root over the line graph of transfers, where a
transfer may follow another into the same account within `HopWindow`. Accounts may repeat;
transfers may not. Each transfer keeps its minimum hop. Layers are admitted in ledger order
until `MaxTransactions`.

## Consequences

- Linear in the transfers scanned, with binary searches on per-account indexes.
- Faithful to how money moves (loops are caught), and deterministic under truncation.
- Distributes naturally: one join per hop for all claims at once (ADR 0003).
