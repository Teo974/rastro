"""DataFrame -> DataFrame transformations shared by the batch and streaming jobs.

Every function here works on a static *or* a streaming DataFrame: the same code
cleans data whether it arrives from Kafka in micro-batches or from a backfill.
"""

from __future__ import annotations

from pyspark.sql import Column, DataFrame
from pyspark.sql import functions as F
from pyspark.sql.types import (
    IntegerType,
    StringType,
    StructField,
    StructType,
)

from rastro.domain import E2E_ID_PATTERN

BUSINESS_TZ = "America/Sao_Paulo"
AMOUNT_PATTERN = r"^[0-9]{1,13}(\.[0-9]{1,2})?$"

_PARTY = StructType([StructField("account_id", StringType()), StructField("ispb", StringType())])

TRANSACTION_SCHEMA = StructType(
    [
        StructField("schema_version", IntegerType()),
        StructField("end_to_end_id", StringType()),
        StructField("settled_at", StringType()),
        StructField("amount", StringType()),
        StructField("currency", StringType()),
        StructField("payer", _PARTY),
        StructField("payee", _PARTY),
    ]
)

CLAIM_SCHEMA = StructType(
    [
        StructField("schema_version", IntegerType()),
        StructField("claim_id", StringType()),
        StructField("root_end_to_end_id", StringType()),
        StructField("victim_account_id", StringType()),
        StructField("reported_at", StringType()),
        StructField("claimed_amount", StringType()),
        StructField("fraud_type", StringType()),
    ]
)

# Bronze keeps the payload untouched plus where it came from.
BRONZE_COLUMNS = ["topic", "partition", "offset", "published_at", "value", "ingested_at"]


def business_date(ts: Column) -> Column:
    """Brazilian business date of a UTC timestamp."""
    return F.to_date(F.from_utc_timestamp(ts, BUSINESS_TZ))


def amount_to_cents(amount: Column) -> Column:
    """Exact decimal-string -> centavos conversion (NULL when malformed)."""
    valid = amount.rlike(AMOUNT_PATTERN)
    return F.when(valid, (amount.cast("decimal(15,2)") * 100).cast("long"))


def _errors(*checks: tuple[Column, str]) -> Column:
    flagged = [F.when(failed, F.lit(code)) for failed, code in checks]
    return F.filter(F.array(*flagged), lambda x: x.isNotNull())


def parse_transactions(bronze: DataFrame) -> DataFrame:
    """Typed transactions with an ``errors`` array (empty = valid)."""
    j = F.from_json(F.col("value"), TRANSACTION_SCHEMA)
    parsed = bronze.select(
        "topic",
        "partition",
        "offset",
        "published_at",
        "ingested_at",
        j.alias("j"),
    ).select(
        "topic",
        "partition",
        "offset",
        "published_at",
        "ingested_at",
        F.col("j").isNull().alias("_unparseable"),
        F.col("j.schema_version").alias("schema_version"),
        F.col("j.end_to_end_id").alias("e2e_id"),
        F.to_timestamp(F.col("j.settled_at")).alias("event_ts"),
        amount_to_cents(F.col("j.amount")).alias("amount_cents"),
        F.col("j.currency").alias("currency"),
        F.col("j.payer.account_id").alias("payer"),
        F.col("j.payer.ispb").alias("payer_ispb"),
        F.col("j.payee.account_id").alias("payee"),
        F.col("j.payee.ispb").alias("payee_ispb"),
    )
    errors = _errors(
        (F.col("_unparseable"), "unparseable_json"),
        (F.coalesce(F.col("schema_version") != 1, F.lit(True)), "unsupported_schema_version"),
        (~F.coalesce(F.col("e2e_id").rlike(E2E_ID_PATTERN), F.lit(False)), "invalid_e2e_id"),
        (F.col("event_ts").isNull(), "invalid_settled_at"),
        (F.coalesce(F.col("amount_cents") <= 0, F.lit(True)), "invalid_amount"),
        (F.coalesce(F.col("currency") != "BRL", F.lit(True)), "invalid_currency"),
        (F.col("payer").isNull() | F.col("payee").isNull(), "missing_party"),
        (F.coalesce(F.col("payer") == F.col("payee"), F.lit(False)), "self_transfer"),
    )
    return (
        parsed.withColumn("errors", errors)
        .withColumn("ts_us", F.unix_micros(F.col("event_ts")))
        .withColumn("business_date", business_date(F.col("event_ts")))
        .drop("_unparseable")
    )


SILVER_TRANSACTION_COLUMNS = [
    "e2e_id",
    "event_ts",
    "ts_us",
    "amount_cents",
    "payer",
    "payer_ispb",
    "payee",
    "payee_ispb",
    "business_date",
]


def valid_transactions(parsed: DataFrame) -> DataFrame:
    return parsed.where(F.size("errors") == 0).select(*SILVER_TRANSACTION_COLUMNS)


def quarantined(parsed: DataFrame) -> DataFrame:
    return parsed.where(F.size("errors") > 0).select(
        "topic", "partition", "offset", "published_at", "ingested_at", "e2e_id", "errors"
    )


def parse_claims(bronze: DataFrame) -> DataFrame:
    j = F.from_json(F.col("value"), CLAIM_SCHEMA)
    parsed = bronze.select(j.alias("j"), "published_at").select(
        F.col("j.claim_id").alias("claim_id"),
        F.col("j.root_end_to_end_id").alias("root_e2e_id"),
        F.col("j.victim_account_id").alias("victim_account_id"),
        F.to_timestamp(F.col("j.reported_at")).alias("reported_at"),
        amount_to_cents(F.col("j.claimed_amount")).alias("claimed_amount_cents"),
        F.col("j.fraud_type").alias("fraud_type"),
    )
    return (
        parsed.where(
            F.col("claim_id").isNotNull()
            & F.col("root_e2e_id").rlike(E2E_ID_PATTERN)
            & F.col("reported_at").isNotNull()
            & (F.col("claimed_amount_cents") > 0)
        )
        .withColumn("reported_us", F.unix_micros(F.col("reported_at")))
        .withColumn("business_date", business_date(F.col("reported_at")))
    )


def ledger_entries(transactions: DataFrame) -> DataFrame:
    """Double-entry view: one debit for the payer, one credit for the payee."""
    debit = transactions.select(
        F.col("payer").alias("account_id"),
        "event_ts",
        "business_date",
        F.lit("OUT").alias("direction"),
        (-F.col("amount_cents")).alias("signed_cents"),
        F.col("payee").alias("counterparty"),
    )
    credit = transactions.select(
        F.col("payee").alias("account_id"),
        "event_ts",
        "business_date",
        F.lit("IN").alias("direction"),
        F.col("amount_cents").alias("signed_cents"),
        F.col("payer").alias("counterparty"),
    )
    return debit.unionByName(credit)


def mule_windows(
    transactions: DataFrame,
    *,
    window: str = "30 minutes",
    slide: str = "5 minutes",
    min_inflow_cents: int = 500_00,
    pass_through: float = 0.8,
) -> DataFrame:
    """Pass-through detector: money that comes in and goes out within ``window``.

    Mule accounts behave like pipes - inflow from several payers, outflow of
    almost the same amount minutes later. Works in streaming (with a watermark
    on ``event_ts``) and in batch.
    """
    entries = ledger_entries(transactions)
    inflow = F.sum(F.when(F.col("direction") == "IN", F.col("signed_cents")).otherwise(0))
    outflow = -F.sum(F.when(F.col("direction") == "OUT", F.col("signed_cents")).otherwise(0))
    stats = entries.groupBy(F.window("event_ts", window, slide).alias("w"), "account_id").agg(
        inflow.alias("inflow_cents"),
        outflow.alias("outflow_cents"),
        F.sum(F.when(F.col("direction") == "IN", 1).otherwise(0)).alias("n_in"),
        F.sum(F.when(F.col("direction") == "OUT", 1).otherwise(0)).alias("n_out"),
    )
    ratio = F.col("outflow_cents") / F.col("inflow_cents")
    return stats.where(
        (F.col("inflow_cents") >= min_inflow_cents)
        & (ratio >= pass_through)
        & (F.col("n_out") >= 1)
    ).select(
        "account_id",
        F.col("w.start").alias("window_start"),
        F.col("w.end").alias("window_end"),
        "inflow_cents",
        "outflow_cents",
        "n_in",
        "n_out",
        F.round(ratio, 4).alias("pass_through_ratio"),
    )
