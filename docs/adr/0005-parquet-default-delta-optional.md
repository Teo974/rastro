# ADR 0005 — Parquet by default, Delta Lake as a flag

**Status:** accepted

## Context

A table format (Delta, Iceberg) brings ACID commits, time travel and `MERGE`. It also needs
JVM packages resolved at session start, which makes a first run slower and depends on Maven
Central being reachable.

## Decision

- Every write in the pipeline is either an append or a (dynamic) partition overwrite — never
  an in-place update — so the code is format-agnostic.
- The default format is **Parquet** with Hive partitioning: zero downloads, runs anywhere Spark
  runs.
- `--lake-format delta` (or `RASTRO_LAKE_FORMAT=delta`) switches every batch and streaming
  writer, every reader (`delta-rs` for the Python side, `delta_scan` for DuckDB) to **Delta
  Lake 4.4**. The `integration` workflow runs the Kafka → Spark → Delta → Postgres path.

## Consequences

- `make demo` works offline after installation.
- Upserts that need `MERGE` live in Postgres (the serving layer), where they belong.
- Moving to Delta (or Iceberg) in production is a configuration change, not a rewrite.
- A Parquet table is managed either by the batch writers or by a streaming file sink
  (`_spark_metadata` log), never both: the CLI records which pipeline built the lake and
  refuses to mix them (`--reset` rebuilds). Delta's transaction log makes the mix safe.
