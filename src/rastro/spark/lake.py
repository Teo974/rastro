"""Batch medallion pipeline: landing -> bronze -> silver -> gold.

* **bronze**  raw payloads as received (one table per topic), never modified;
* **silver**  typed, validated, de-duplicated facts + a quarantine table;
* **gold**    daily balance snapshots and pass-through (mule) alerts.

Every write is idempotent: re-running a day replaces that day's partitions
(dynamic partition overwrite), so Airflow retries and backfills are safe.
"""

from __future__ import annotations

from dataclasses import dataclass
from pathlib import Path

from pyspark.sql import DataFrame, SparkSession, Window
from pyspark.sql import functions as F
from pyspark.sql.types import StringType, StructField, StructType

from rastro.config import Settings
from rastro.spark.transforms import (
    amount_to_cents,
    business_date,
    ledger_entries,
    mule_windows,
    parse_claims,
    parse_transactions,
    quarantined,
    valid_transactions,
)

TOPICS = {"pix_transactions": "pix.transactions.v1", "med_claims": "med.claims.v1"}

ACCOUNT_SCHEMA = StructType(
    [
        StructField("account_id", StringType()),
        StructField("ispb", StringType()),
        StructField("holder_type", StringType()),
        StructField("segment", StringType()),
        StructField("opened_at", StringType()),
    ]
)
BALANCE_SCHEMA = StructType(
    [
        StructField("account_id", StringType()),
        StructField("as_of", StringType()),
        StructField("balance", StringType()),
    ]
)


# ----------------------------------------------------------------------------- table I/O


def read_table(spark: SparkSession, settings: Settings, layer: str, name: str) -> DataFrame:
    return spark.read.format(settings.lake_format).load(settings.table(layer, name))


def write_table(
    df: DataFrame,
    settings: Settings,
    layer: str,
    name: str,
    *,
    partition_by: list[str] | None = None,
    full_refresh: bool = False,
) -> None:
    """Overwrite a table. Partitioned tables only replace the partitions present in
    ``df`` unless ``full_refresh`` is set."""
    writer = df.write.format(settings.lake_format).mode("overwrite")
    if partition_by:
        writer = writer.partitionBy(*partition_by).option(
            "partitionOverwriteMode", "static" if full_refresh else "dynamic"
        )
    if settings.lake_format == "delta":
        writer = writer.option("overwriteSchema", "true") if full_refresh else writer
    writer.save(settings.table(layer, name))


def table_exists(settings: Settings, layer: str, name: str) -> bool:
    return Path(settings.table(layer, name)).exists()


# ----------------------------------------------------------------------------- bronze


def ingest_bronze(spark: SparkSession, settings: Settings) -> dict[str, int]:
    """Copy landing files (what Kafka would deliver) into bronze, untouched."""
    counts: dict[str, int] = {}
    for table, topic in TOPICS.items():
        source = settings.landing_dir / topic
        if not source.exists():
            raise FileNotFoundError(f"{source} not found - run `rastro simulate` first")
        raw = spark.read.text(str(source)).select(
            F.lit(topic).alias("topic"),
            F.lit(None).cast("int").alias("partition"),
            F.monotonically_increasing_id().alias("offset"),  # file ingestion: pseudo-offset
            F.lit(None).cast("timestamp").alias("published_at"),
            F.col("value"),
            F.current_timestamp().alias("ingested_at"),
        )
        raw = raw.withColumn("ingest_date", F.to_date("ingested_at"))
        write_table(raw, settings, "bronze", table, partition_by=["ingest_date"], full_refresh=True)
        counts[table] = read_table(spark, settings, "bronze", table).count()
    return counts


# ----------------------------------------------------------------------------- silver


def dedup_latest_first(df: DataFrame, key: str) -> DataFrame:
    """Keep the first delivery of every key (Kafka offset order)."""
    w = Window.partitionBy(key).orderBy(F.col("published_at").asc_nulls_last(), "offset")
    return df.withColumn("_rn", F.row_number().over(w)).where("_rn = 1").drop("_rn")


def build_silver(spark: SparkSession, settings: Settings) -> dict[str, int]:
    bronze_tx = read_table(spark, settings, "bronze", "pix_transactions")
    parsed = parse_transactions(bronze_tx).cache()
    first_seen = dedup_latest_first(parsed.where(F.size("errors") == 0), "e2e_id")
    write_table(
        valid_transactions(first_seen),
        settings,
        "silver",
        "pix_transactions",
        partition_by=["business_date"],
    )
    write_table(quarantined(parsed), settings, "silver", "quarantine", full_refresh=True)

    claims = parse_claims(read_table(spark, settings, "bronze", "med_claims"))
    write_table(
        claims.dropDuplicates(["claim_id"]), settings, "silver", "med_claims", full_refresh=True
    )
    build_reference(spark, settings)
    parsed.unpersist()

    return {
        "silver.pix_transactions": read_table(
            spark, settings, "silver", "pix_transactions"
        ).count(),
        "silver.quarantine": read_table(spark, settings, "silver", "quarantine").count(),
        "silver.med_claims": read_table(spark, settings, "silver", "med_claims").count(),
    }


def build_reference(spark: SparkSession, settings: Settings) -> None:
    """Account registry and opening balances (snapshots exported by the core banking)."""
    reference = settings.landing_dir / "reference"
    accounts = spark.read.schema(ACCOUNT_SCHEMA).json(str(reference / "accounts.jsonl"))
    accounts = accounts.withColumn("opened_at", F.to_timestamp("opened_at"))
    write_table(accounts, settings, "silver", "accounts", full_refresh=True)

    opening = spark.read.schema(BALANCE_SCHEMA).json(str(reference / "opening_balances.jsonl"))
    opening = opening.select(
        "account_id",
        F.to_timestamp("as_of").alias("as_of"),
        amount_to_cents(F.col("balance")).alias("balance_cents"),
    ).withColumn("business_date", business_date(F.col("as_of")))
    write_table(opening, settings, "silver", "opening_balances", full_refresh=True)


# ----------------------------------------------------------------------------- gold


def build_balances(spark: SparkSession, settings: Settings) -> int:
    """Dense daily balance snapshot per account (the bank's *saldo diário*).

    ``opening_cents`` of day D = opening balance + every net flow before D; the
    tracer reads it to start a replay without scanning an account's full history.
    """
    snapshot = daily_balances(
        read_table(spark, settings, "silver", "pix_transactions"),
        read_table(spark, settings, "silver", "opening_balances"),
        read_table(spark, settings, "silver", "accounts"),
    )
    write_table(
        snapshot, settings, "gold", "account_balances_daily", partition_by=["business_date"]
    )
    return snapshot.count()


def daily_balances(tx: DataFrame, opening: DataFrame, accounts: DataFrame) -> DataFrame:
    accounts = accounts.select("account_id")
    bounds = tx.agg(F.max("business_date").alias("hi")).join(
        opening.agg(F.min("business_date").alias("lo"))
    )
    dates = bounds.select(F.explode(F.sequence("lo", "hi")).alias("business_date"))
    net = (
        ledger_entries(tx)
        .groupBy("account_id", "business_date")
        .agg(F.sum("signed_cents").alias("net_cents"))
    )
    grid = (
        accounts.crossJoin(dates)
        .join(net, ["account_id", "business_date"], "left")
        .join(
            opening.select("account_id", F.col("balance_cents").alias("start_cents")),
            "account_id",
            "left",
        )
        .fillna(0, subset=["net_cents", "start_cents"])
    )
    before = (
        Window.partitionBy("account_id")
        .orderBy("business_date")
        .rowsBetween(Window.unboundedPreceding, -1)
    )
    return grid.select(
        "account_id",
        "business_date",
        (F.col("start_cents") + F.coalesce(F.sum("net_cents").over(before), F.lit(0))).alias(
            "opening_cents"
        ),
        "net_cents",
    ).withColumn("closing_cents", F.col("opening_cents") + F.col("net_cents"))


def build_mule_alerts(spark: SparkSession, settings: Settings) -> int:
    tx = read_table(spark, settings, "silver", "pix_transactions")
    alerts = mule_windows(tx).withColumn("business_date", business_date(F.col("window_start")))
    write_table(alerts, settings, "gold", "mule_alerts", partition_by=["business_date"])
    return alerts.count()


@dataclass(frozen=True, slots=True)
class LakeReport:
    bronze: dict[str, int]
    silver: dict[str, int]
    balance_rows: int
    mule_alerts: int


def build_lake(spark: SparkSession, settings: Settings) -> LakeReport:
    bronze = ingest_bronze(spark, settings)
    silver = build_silver(spark, settings)
    return LakeReport(
        bronze, silver, build_balances(spark, settings), build_mule_alerts(spark, settings)
    )
