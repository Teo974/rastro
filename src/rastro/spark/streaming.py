"""Structured Streaming: Kafka -> bronze / silver / alerts, and claim-triggered tracing.

The transformations are the batch ones (:mod:`rastro.spark.transforms`); only the
source and the triggers change. Each sink is its own query with its own
checkpoint, so a slow sink never holds back a fast one and each can be replayed
independently.

Delivery semantics
------------------
* lake sinks: exactly-once (Spark's file/Delta sink commit protocol + checkpoint);
* Postgres sinks: at-least-once delivery + idempotent upserts = exactly-once state;
* duplicates: ``dropDuplicatesWithinWatermark`` on the end-to-end id. Events later
  than the watermark are dropped by the stream and repaired by the daily batch,
  which rebuilds silver from the complete bronze copy.

``--source files`` replays the landing folder one hourly file per micro-batch,
which exercises exactly the same code without a broker (used by the tests).
"""

from __future__ import annotations

import time
from collections.abc import Callable
from dataclasses import dataclass, field

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F
from pyspark.sql.streaming.query import StreamingQuery
from pyspark.sql.streaming.readwriter import DataStreamWriter

from rastro.config import Settings
from rastro.domain import AllocationRule, TrackingParams
from rastro.spark.lake import TOPICS, build_reference, daily_balances, read_table
from rastro.spark.trace import trace_claims
from rastro.spark.transforms import (
    business_date,
    mule_windows,
    parse_claims,
    parse_transactions,
    quarantined,
    valid_transactions,
)

WATERMARK = "10 minutes"


@dataclass(frozen=True, slots=True)
class StreamOptions:
    source: str = "files"  # files | kafka
    once: bool = True  # availableNow: process what is there, then stop
    trigger_seconds: int = 10
    files_per_trigger: int = 1  # file replay: one hourly file per micro-batch
    max_offsets_per_trigger: int | None = None
    params: TrackingParams = field(default_factory=TrackingParams)
    rules: tuple[AllocationRule, ...] = (AllocationRule.LIBR, AllocationRule.FIFO)


def read_source(
    spark: SparkSession, settings: Settings, topic: str, opts: StreamOptions, *, drain: bool = False
) -> DataFrame:
    """``drain`` reads everything available in one micro-batch (claims in replay mode)."""
    if opts.source == "kafka":
        reader = (
            spark.readStream.format("kafka")
            .option("kafka.bootstrap.servers", settings.kafka_bootstrap)
            .option("subscribe", topic)
            .option("startingOffsets", "earliest")
            .option("failOnDataLoss", "false")
        )
        if opts.max_offsets_per_trigger and not drain:
            reader = reader.option("maxOffsetsPerTrigger", opts.max_offsets_per_trigger)
        return reader.load().select(
            "topic",
            "partition",
            "offset",
            F.col("timestamp").alias("published_at"),
            F.col("value").cast("string").alias("value"),
            F.current_timestamp().alias("ingested_at"),
        )
    per_trigger = 100_000 if drain and opts.once else opts.files_per_trigger
    reader = spark.readStream.format("text").option("maxFilesPerTrigger", per_trigger)
    return reader.load(str(settings.landing_dir / topic)).select(
        F.lit(topic).alias("topic"),
        F.lit(None).cast("int").alias("partition"),
        F.lit(None).cast("long").alias("offset"),
        F.lit(None).cast("timestamp").alias("published_at"),
        "value",
        F.current_timestamp().alias("ingested_at"),
    )


def _with_trigger(writer: DataStreamWriter, opts: StreamOptions) -> DataStreamWriter:
    if opts.once:
        return writer.trigger(availableNow=True)
    return writer.trigger(processingTime=f"{opts.trigger_seconds} seconds")


def _to_lake(
    df: DataFrame,
    settings: Settings,
    opts: StreamOptions,
    layer: str,
    name: str,
    partition_by: list[str] | None = None,
) -> StreamingQuery:
    query = f"{layer}_{name}"
    writer = (
        df.writeStream.format(settings.lake_format)
        .outputMode("append")
        .queryName(query)
        .option("checkpointLocation", str(settings.checkpoint_dir / query))
    )
    if partition_by:
        writer = writer.partitionBy(*partition_by)
    return _with_trigger(writer, opts).start(settings.table(layer, name))


def transaction_queries(
    spark: SparkSession, settings: Settings, opts: StreamOptions
) -> list[Callable[[], StreamingQuery]]:
    """Query starters, in dependency order (bronze, silver, quarantine, alerts)."""

    def raw() -> DataFrame:
        return read_source(spark, settings, TOPICS["pix_transactions"], opts)

    def deduped() -> DataFrame:
        return (
            valid_transactions(parse_transactions(raw()))
            .withWatermark("event_ts", WATERMARK)
            .dropDuplicatesWithinWatermark(["e2e_id"])
        )

    def alerts() -> DataFrame:
        return mule_windows(deduped()).withColumn(
            "business_date", business_date(F.col("window_start"))
        )

    starters: list[Callable[[], StreamingQuery]] = [
        lambda: _to_lake(
            raw().withColumn("ingest_date", F.to_date("ingested_at")),
            settings,
            opts,
            "bronze",
            "pix_transactions",
            ["ingest_date"],
        ),
        lambda: _to_lake(
            deduped(), settings, opts, "silver", "pix_transactions", ["business_date"]
        ),
        lambda: _to_lake(
            quarantined(parse_transactions(raw())), settings, opts, "silver", "quarantine"
        ),
        lambda: _to_lake(alerts(), settings, opts, "gold", "mule_alerts", ["business_date"]),
    ]

    if settings.pg_dsn:
        dsn = settings.pg_dsn

        def to_postgres(batch: DataFrame, batch_id: int) -> None:
            from rastro.serving import connect, upsert_mule_alerts

            frame = batch.toPandas()
            if not frame.empty:
                with connect(dsn) as conn:
                    upsert_mule_alerts(conn, frame)

        def pg_alerts() -> StreamingQuery:
            writer = (
                alerts()
                .writeStream.outputMode("append")
                .queryName("postgres_mule_alerts")
                .option("checkpointLocation", str(settings.checkpoint_dir / "postgres_mule_alerts"))
                .foreachBatch(to_postgres)
            )
            return _with_trigger(writer, opts).start()

        starters.append(pg_alerts)
    return starters


def claims_query(spark: SparkSession, settings: Settings, opts: StreamOptions) -> StreamingQuery:
    """Trace every claim as soon as it lands (MED 2.0 "interactive flow")."""

    def process(batch: DataFrame, batch_id: int) -> None:
        claims = batch.dropDuplicates(["claim_id"]).localCheckpoint()
        if claims.isEmpty():
            return
        tagged = claims.withColumn("batch_id", F.lit(batch_id))
        # partition-per-batch + dynamic overwrite: a retried micro-batch rewrites itself
        tagged.write.format(settings.lake_format).mode("overwrite").partitionBy("batch_id").option(
            "partitionOverwriteMode", "dynamic"
        ).save(settings.table("silver", "med_claims_stream"))

        tx = read_table(spark, settings, "silver", "pix_transactions")
        accounts = read_table(spark, settings, "silver", "accounts")
        balances = daily_balances(
            tx, read_table(spark, settings, "silver", "opening_balances"), accounts
        )
        out = trace_claims(tx, claims, balances, accounts, opts.params, opts.rules)
        recs = out.recommendations.withColumn("batch_id", F.lit(batch_id)).localCheckpoint()
        recs.write.format(settings.lake_format).mode("overwrite").partitionBy("batch_id").option(
            "partitionOverwriteMode", "dynamic"
        ).save(settings.table("gold", "infraction_recommendations_stream"))
        if settings.pg_dsn:
            from rastro.serving import connect, upsert_recommendations

            with connect(settings.pg_dsn) as conn:
                upsert_recommendations(conn, recs.toPandas(), run_id=f"stream-{batch_id}")

    claims = parse_claims(read_source(spark, settings, TOPICS["med_claims"], opts, drain=True))
    writer = (
        claims.writeStream.queryName("trace_claims")
        .option("checkpointLocation", str(settings.checkpoint_dir / "trace_claims"))
        .foreachBatch(process)
    )
    return _with_trigger(writer, opts).start()


def _input_rows(progress: object) -> int:
    value = getattr(progress, "numInputRows", None)
    if value is None and isinstance(progress, dict):
        value = progress.get("numInputRows")
    return int(value or 0)


def run(spark: SparkSession, settings: Settings, opts: StreamOptions) -> dict[str, int]:
    """Start the pipeline. With ``once`` the queries drain the source in dependency
    order and the function returns the number of input rows per query."""
    build_reference(spark, settings)
    starters = [
        *transaction_queries(spark, settings, opts),
        lambda: claims_query(spark, settings, opts),
    ]
    if opts.once:
        processed: dict[str, int] = {}
        for start in starters:
            query = start()
            query.awaitTermination()
            if query.exception():
                raise RuntimeError(f"{query.name} failed: {query.exception()}")
            processed[query.name] = sum(_input_rows(p) for p in query.recentProgress)
        return processed

    queries = [start() for start in starters]
    try:
        while all(q.isActive for q in queries):
            time.sleep(5)
    finally:
        for q in queries:
            q.stop()
    failed = [q for q in queries if q.exception()]
    if failed:
        raise RuntimeError(f"{failed[0].name} failed: {failed[0].exception()}")
    return {}
