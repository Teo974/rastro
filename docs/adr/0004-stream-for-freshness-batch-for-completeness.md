# ADR 0004 — Stream for freshness, batch for completeness

**Status:** accepted

## Context

The evaluation shows that recoveries fall by 23% with an hourly pipeline and to the MED 1.0
level with a daily one: freshness is worth money. But streaming deduplication needs a
watermark, and events later than the watermark are dropped.

## Decision

- **Streaming** (Spark Structured Streaming on Kafka) maintains silver, alerts and
  notifications within seconds, with a 10-minute watermark.
- **Bronze** keeps every delivered record unconditionally.
- **Nightly batch** (Airflow) rebuilds silver and gold from bronze, gates on quality checks,
  re-traces every claim on the complete ledger and republishes. All writes are idempotent.
- Transformations live in one module used by both paths.

## Consequences

- The stream optimises for latency without carrying the burden of perfect completeness.
- Two runs of the same code; the batch output is the system of record for analytics.
- A late original event can make a streaming notification temporarily incomplete — corrected
  by the next nightly run.
