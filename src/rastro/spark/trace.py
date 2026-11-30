"""Distributed tracer: thousands of claims at once, same answers as the online engine.

1. **Frontier expansion.** All claims expand together, one hop per iteration: the
   frontier (transfers that brought money into an account) is joined to the
   transfers that left that account inside the hop window. A ``left_anti`` join
   against what was already discovered keeps the minimum hop; a window function
   enforces ``MaxTransactions`` per claim in ledger order. Each iteration is
   ``localCheckpoint``-ed so the plan does not grow with the number of hops.
2. **Replay.** The ledger slice of every claim (transfers touching its accounts
   since the root) and the accounts' opening balances (daily snapshot + intraday
   flows before the root) are *cogrouped* by claim and handed to the plain-Python
   allocation kernel in ``applyInPandas``.

Because step 2 runs :func:`rastro.tracing.allocate` itself and step 1 mirrors
:func:`rastro.tracing.build_tracking_graph` rule for rule, ``tests/test_spark_parity``
can demand bit-for-bit equality with the online engine.
"""

from __future__ import annotations

from collections.abc import Iterable, Sequence
from dataclasses import dataclass

import pandas as pd
from pyspark.sql import Column, DataFrame, Window
from pyspark.sql import functions as F
from pyspark.sql.types import IntegerType, LongType, StringType, StructField, StructType

from rastro.domain import AllocationRule, TrackingParams, Transfer
from rastro.spark.transforms import business_date
from rastro.tracing.allocation import allocate

ALLOCATION_SCHEMA = StructType(
    [
        StructField("claim_id", StringType()),
        StructField("rule", StringType()),
        StructField("record", StringType()),  # HOLDING | SUMMARY
        StructField("account", StringType()),
        StructField("hop", IntegerType()),
        StructField("action", StringType()),
        StructField("amount_cents", LongType()),
        StructField("balance_cents", LongType()),
        StructField("exited_cents", LongType()),
        StructField("returned_cents", LongType()),
        StructField("gap_cents", LongType()),
        StructField("root_amount_cents", LongType()),
    ]
)

_TX_COLS = ["ts_us", "e2e_id", "payer", "payee", "amount_cents"]


@dataclass(frozen=True, slots=True)
class TraceOutputs:
    edges: DataFrame  # claim_id, hop, transfer columns
    graphs: DataFrame  # claim_id, n_edges, depth, truncated, n_accounts
    recommendations: DataFrame  # claim_id, rule, rank, account, hop, action, amount, balance
    summary: DataFrame  # claim_id, rule, totals


def _later_than(t_ts: str, t_e2e: str, ref_ts: str, ref_e2e: str, *, inclusive: bool) -> Column:
    """Ledger order comparison on (ts_us, e2e_id)."""
    tie = F.col(t_e2e) >= F.col(ref_e2e) if inclusive else F.col(t_e2e) > F.col(ref_e2e)
    return (F.col(t_ts) > F.col(ref_ts)) | ((F.col(t_ts) == F.col(ref_ts)) & tie)


def expand_graphs(
    transfers: DataFrame,
    roots: DataFrame,
    terminal: DataFrame,
    params: TrackingParams,
) -> tuple[DataFrame, DataFrame]:
    """Return ``(edges, truncated_claims)``.

    ``transfers``: ts_us, e2e_id, payer, payee, amount_cents
    ``roots``:     claim_id, as_of_us + the root transfer columns
    ``terminal``:  account_id of accounts that are never expanded
    """
    t = transfers.select(*_TX_COLS).alias("t")
    ctx = roots.select("claim_id", "as_of_us", F.col("payer").alias("victim"))
    edges = roots.select("claim_id", F.lit(1).alias("hop"), *_TX_COLS).localCheckpoint()
    frontier = edges.select(
        "claim_id",
        F.col("payee").alias("account"),
        F.col("ts_us").alias("in_ts"),
        F.col("e2e_id").alias("in_e2e"),
    )
    truncated = roots.select("claim_id").limit(0)
    window_us = params.hop_window_us

    for hop in range(2, params.max_hops + 1):
        f = (
            frontier.join(
                F.broadcast(terminal), frontier.account == terminal.account_id, "left_anti"
            )
            .join(F.broadcast(ctx), "claim_id")
            .alias("f")
        )
        cond = (
            (F.col("f.account") == F.col("t.payer"))
            & (F.col("t.amount_cents") >= params.min_transaction_amount_cents)
            & _later_than("t.ts_us", "t.e2e_id", "f.in_ts", "f.in_e2e", inclusive=False)
            & (F.col("t.ts_us") <= F.least(F.col("f.in_ts") + window_us, F.col("f.as_of_us")))
            & (F.col("t.payee") != F.col("f.victim"))
        )
        candidates = (
            f.join(t, cond)
            .select("f.claim_id", *[F.col(f"t.{c}") for c in _TX_COLS])
            .dropDuplicates(["claim_id", "e2e_id"])
            .join(edges.select("claim_id", "e2e_id"), ["claim_id", "e2e_id"], "left_anti")
            .localCheckpoint()
        )
        if candidates.isEmpty():
            break

        used = edges.groupBy("claim_id").agg(F.count("*").alias("used"))
        order = Window.partitionBy("claim_id").orderBy("ts_us", "e2e_id")
        ranked = (
            candidates.join(used, "claim_id")
            .withColumn("rk", F.row_number().over(order))
            .withColumn("room", F.lit(params.max_transactions) - F.col("used"))
            .localCheckpoint()
        )
        cut = ranked.where(F.col("rk") > F.col("room")).select("claim_id").distinct()
        kept = ranked.where(F.col("rk") <= F.col("room")).select("claim_id", *_TX_COLS)

        edges = edges.unionByName(kept.withColumn("hop", F.lit(hop))).localCheckpoint()
        truncated = truncated.unionByName(cut).localCheckpoint()
        frontier = (
            kept.join(cut, "claim_id", "left_anti")
            .select(
                "claim_id",
                F.col("payee").alias("account"),
                F.col("ts_us").alias("in_ts"),
                F.col("e2e_id").alias("in_e2e"),
            )
            .localCheckpoint()
        )
    return edges, truncated.distinct()


def _allocation_udf(rules: Sequence[AllocationRule]):  # type: ignore[no-untyped-def]
    def run(events: pd.DataFrame, accounts: pd.DataFrame) -> pd.DataFrame:
        claim_id = str(accounts["claim_id"].iloc[0])
        root_e2e = str(accounts["root_e2e_id"].iloc[0])
        ordered = events.sort_values(["ts_us", "e2e_id"], kind="mergesort")
        transfers = [
            Transfer(int(ts), str(e2e), str(payer), str(payee), int(cents))
            for ts, e2e, payer, payee, cents in ordered[_TX_COLS].itertuples(index=False, name=None)
        ]
        root = next(x for x in transfers if x.e2e_id == root_e2e)
        tracked = frozenset(accounts["account"].astype(str))
        terminal = frozenset(accounts.loc[accounts["is_terminal"], "account"].astype(str))
        opening = {
            str(a): int(o)
            for a, o, term in accounts[["account", "opening_cents", "is_terminal"]].itertuples(
                index=False, name=None
            )
            if not term
        }
        hops = {
            str(a): int(h)
            for a, h in accounts[["account", "hop"]].itertuples(index=False, name=None)
        }
        rows: list[tuple[object, ...]] = []
        for rule in rules:
            alloc = allocate(root, tracked, transfers, opening, rule, terminal=terminal)
            for account, cents in alloc.traced_cents.items():
                rows.append(
                    (
                        claim_id,
                        rule.value,
                        "HOLDING",
                        account,
                        hops[account],
                        "BLOCK",
                        cents,
                        alloc.balance_cents[account],
                        None,
                        None,
                        None,
                        None,
                    )
                )
            for account, cents in alloc.absorbed_cents.items():
                rows.append(
                    (
                        claim_id,
                        rule.value,
                        "HOLDING",
                        account,
                        hops[account],
                        "ESCALATE",
                        cents,
                        None,
                        None,
                        None,
                        None,
                        None,
                    )
                )
            rows.append(
                (
                    claim_id,
                    rule.value,
                    "SUMMARY",
                    None,
                    None,
                    None,
                    alloc.total_traced_cents,
                    None,
                    alloc.exited_cents,
                    alloc.returned_cents,
                    alloc.gap_cents,
                    alloc.root_amount_cents,
                )
            )
        return pd.DataFrame(rows, columns=[f.name for f in ALLOCATION_SCHEMA.fields])

    return run


def trace_claims(
    transfers: DataFrame,
    claims: DataFrame,
    balances_daily: DataFrame,
    accounts: DataFrame,
    params: TrackingParams,
    rules: Iterable[AllocationRule] = tuple(AllocationRule),
    *,
    terminal_segments: Sequence[str] = ("VASP",),
    as_of_col: str = "reported_us",
) -> TraceOutputs:
    """Trace every claim in ``claims`` against the ledger as known at ``as_of_col``."""
    rules = tuple(rules)
    t = transfers.select(*_TX_COLS, "business_date")
    terminal = accounts.where(F.col("segment").isin(*terminal_segments)).select("account_id")

    roots = (
        claims.select("claim_id", "root_e2e_id", F.col(as_of_col).alias("as_of_us"))
        .join(t, F.col("root_e2e_id") == F.col("e2e_id"))
        .where(F.col("ts_us") <= F.col("as_of_us"))
        .withColumn("root_date", business_date(F.timestamp_micros("ts_us")))
        .localCheckpoint()
    )
    # Static date range of this batch of claims: lets Spark prune partitions.
    lo, hi = roots.agg(
        F.min("root_date"), F.max(business_date(F.timestamp_micros("as_of_us")))
    ).first() or (None, None)
    if lo is not None and hi is not None:
        t = t.where(F.col("business_date").between(lo, hi))

    edges, truncated = expand_graphs(t, roots, terminal, params)

    tracked = (
        edges.groupBy("claim_id", F.col("payee").alias("account"))
        .agg(F.min("hop").alias("hop"))
        .join(
            terminal.withColumn("is_terminal", F.lit(True)),
            F.col("account") == F.col("account_id"),
            "left",
        )
        .select(
            "claim_id",
            "account",
            "hop",
            F.coalesce("is_terminal", F.lit(False)).alias("is_terminal"),
        )
    )
    ctx = roots.select(
        "claim_id",
        "as_of_us",
        "root_date",
        F.col("ts_us").alias("root_ts"),
        F.col("e2e_id").alias("root_e2e"),
    )
    replayed = (
        tracked.where(~F.col("is_terminal")).select("claim_id", "account").join(ctx, "claim_id")
    )

    def touching(side: str) -> DataFrame:
        return replayed.join(t, F.col("account") == F.col(side))

    in_slice = _later_than("ts_us", "e2e_id", "root_ts", "root_e2e", inclusive=True) & (
        F.col("ts_us") <= F.col("as_of_us")
    )
    events = (
        touching("payer")
        .unionByName(touching("payee"))
        .where(in_slice)
        .select("claim_id", *_TX_COLS)
        .unionByName(roots.select("claim_id", *_TX_COLS))
        .dropDuplicates(["claim_id", "e2e_id"])
        .localCheckpoint()  # fresh lineage: cogroup needs two independent sides
    )

    # Opening balance at the root = snapshot of the root's business day + intraday
    # flows strictly before the root transfer.
    before_root = ~_later_than("ts_us", "e2e_id", "root_ts", "root_e2e", inclusive=True) & (
        F.col("business_date") == F.col("root_date")
    )
    intraday = (
        touching("payer")
        .withColumn("signed", -F.col("amount_cents"))
        .unionByName(touching("payee").withColumn("signed", F.col("amount_cents")))
        .where(before_root)
        .groupBy("claim_id", "account")
        .agg(F.sum("signed").alias("intraday_cents"))
    )
    snapshot = balances_daily.select(
        F.col("account_id").alias("account"),
        F.col("business_date").alias("root_date"),
        "opening_cents",
    )
    accounts_in = (
        tracked.join(ctx.select("claim_id", "root_date", "root_e2e"), "claim_id")
        .join(snapshot, ["account", "root_date"], "left")
        .join(intraday, ["claim_id", "account"], "left")
        .select(
            "claim_id",
            "account",
            "hop",
            "is_terminal",
            (F.coalesce("opening_cents", F.lit(0)) + F.coalesce("intraday_cents", F.lit(0))).alias(
                "opening_cents"
            ),
            F.col("root_e2e").alias("root_e2e_id"),
        )
        .localCheckpoint()
    )

    allocations = (
        events.groupBy("claim_id")
        .cogroup(accounts_in.groupBy("claim_id"))
        .applyInPandas(_allocation_udf(rules), schema=ALLOCATION_SCHEMA)
        .localCheckpoint()
    )

    rank = Window.partitionBy("claim_id", "rule").orderBy(
        F.col("amount_cents").desc(), F.col("hop").asc(), F.col("account").asc()
    )
    ispb = accounts.select(F.col("account_id").alias("account"), "ispb")
    recommendations = (
        allocations.where((F.col("record") == "HOLDING") & (F.col("amount_cents") >= 1))
        .withColumn("rank", F.row_number().over(rank))
        .join(F.broadcast(ispb), "account", "left")
        .select(
            "claim_id",
            "rule",
            "rank",
            "account",
            "ispb",
            "hop",
            "action",
            "amount_cents",
            "balance_cents",
        )
    )
    graphs = (
        edges.groupBy("claim_id")
        .agg(F.count("*").alias("n_edges"), F.max("hop").alias("depth"))
        .join(tracked.groupBy("claim_id").agg(F.count("*").alias("n_accounts")), "claim_id")
        .join(truncated.withColumn("truncated", F.lit(True)), "claim_id", "left")
        .fillna(False, subset=["truncated"])
    )
    absorbed = (
        allocations.where(F.col("action") == "ESCALATE")
        .groupBy("claim_id", "rule")
        .agg(F.sum("amount_cents").alias("absorbed_cents"))
    )
    summary = (
        allocations.where(F.col("record") == "SUMMARY")
        .select(
            "claim_id",
            "rule",
            F.col("amount_cents").alias("traced_cents"),
            "exited_cents",
            "returned_cents",
            "gap_cents",
            "root_amount_cents",
        )
        .join(absorbed, ["claim_id", "rule"], "left")
        .fillna(0, subset=["absorbed_cents"])
    )
    return TraceOutputs(
        edges=edges, graphs=graphs, recommendations=recommendations, summary=summary
    )
