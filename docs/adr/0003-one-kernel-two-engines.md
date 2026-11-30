# ADR 0003 — One allocation kernel for the online, batch and streaming tracers

**Status:** accepted

## Context

Claims must be answered in seconds (streaming), re-traced nightly on complete data (batch)
and explored interactively (CLI). Three implementations of the allocation rules would drift.

## Decision

- The allocation kernel is plain Python (`rastro.tracing.allocate`), stateful per account and
  sequential per claim — which is what the problem is.
- Spark distributes the **graph expansion** (joins) and the **data gathering** (ledger slice
  and opening balances per claim), then calls the kernel per claim with a cogrouped
  `applyInPandas`.
- The streaming job calls the distributed tracer in `foreachBatch`.

## Consequences

- Parallelism is across claims, never within one; a claim's slice is bounded by
  `MaxTransactions` and the time window, so it fits a worker comfortably.
- A parity test asserts identical outputs for every claim; a divergence is a failing test, not
  a production incident.
- Python UDF overhead is paid once per claim, not per transfer.
