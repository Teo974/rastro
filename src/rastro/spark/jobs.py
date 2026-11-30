"""Batch entry points used by the CLI and the Airflow DAG."""

from __future__ import annotations

import json
import uuid
from collections.abc import Iterable
from dataclasses import asdict

from pyspark.sql import SparkSession
from pyspark.sql import functions as F

from rastro.config import Settings
from rastro.domain import AllocationRule, TrackingParams
from rastro.spark.lake import read_table, write_table
from rastro.spark.trace import TraceOutputs, trace_claims


def run_trace_batch(
    spark: SparkSession,
    settings: Settings,
    params: TrackingParams,
    rules: Iterable[AllocationRule] = tuple(AllocationRule),
    *,
    claims_filter: str | None = None,
) -> dict[str, int]:
    """Trace every claim in silver (or those matching ``claims_filter``) and publish
    the gold tables. Runs are tagged with a ``run_id`` and the parameters used."""
    claims = read_table(spark, settings, "silver", "med_claims")
    if claims_filter:
        claims = claims.where(claims_filter)
    out = trace_claims(
        read_table(spark, settings, "silver", "pix_transactions"),
        claims,
        read_table(spark, settings, "gold", "account_balances_daily"),
        read_table(spark, settings, "silver", "accounts"),
        params,
        rules,
    )
    publish(settings, out, params)
    return {
        "claims": out.graphs.count(),
        "edges": out.edges.count(),
        "recommendations": out.recommendations.count(),
    }


def publish(settings: Settings, out: TraceOutputs, params: TrackingParams) -> None:
    run_id = uuid.uuid4().hex[:12]
    meta = [
        F.lit(run_id).alias("run_id"),
        F.lit(json.dumps(asdict(params), sort_keys=True)).alias("params"),
        F.current_timestamp().alias("traced_at"),
    ]
    write_table(out.edges.select("*", *meta), settings, "gold", "trace_edges", full_refresh=True)
    write_table(out.graphs.select("*", *meta), settings, "gold", "trace_graphs", full_refresh=True)
    write_table(
        out.recommendations.select("*", *meta),
        settings,
        "gold",
        "infraction_recommendations",
        full_refresh=True,
    )
    write_table(
        out.summary.select("*", *meta), settings, "gold", "trace_summary", full_refresh=True
    )
