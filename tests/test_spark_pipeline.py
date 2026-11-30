"""Batch lake + distributed tracer. The key test: Spark == online engine, to the centavo."""

from __future__ import annotations

import json

import pandas as pd
import pytest

from rastro.domain import AllocationRule, TrackingParams
from rastro.lakeio import load_claims, load_ledger, load_terminal_accounts, read_pandas
from rastro.simulator import landing_records
from rastro.tracing import trace_claim

pytestmark = pytest.mark.spark


def test_silver_is_exactly_the_settled_ledger(lake, spark_world):
    settings, report = lake
    ledger = load_ledger(settings)
    assert len(ledger) == len(spark_world.transfers)  # duplicates removed, nothing lost
    assert all(ledger.get(t.e2e_id) == t for t in spark_world.transfers)

    malformed = 0
    for _, topic, payload in landing_records(spark_world):
        if topic != "pix.transactions.v1":
            continue
        record = json.loads(payload)
        ok = (
            len(record["end_to_end_id"]) == 32
            and not record["amount"].startswith("-")
            and record["payer"] != record["payee"]
        )
        malformed += not ok
    assert report.silver["silver.quarantine"] == malformed


def test_daily_snapshots_close_on_the_ledger_balance(lake, spark_world):
    settings, _ = lake
    ledger = load_ledger(settings)
    snap = read_pandas(settings, "gold", "account_balances_daily")
    last = snap[snap["business_date"] == snap["business_date"].max()]
    end = max(t.ts_us for t in spark_world.transfers)
    sample = last.sample(200, random_state=0)
    for account, closing in sample[["account_id", "closing_cents"]].itertuples(
        index=False, name=None
    ):
        assert closing == ledger.balance_at(account, end)


def test_mule_alerts_concentrate_on_mule_accounts(lake, spark_world):
    settings, _ = lake
    alerts = read_pandas(settings, "gold", "mule_alerts")
    roles = pd.Series(spark_world.role_of)
    flagged = roles.reindex(alerts["account_id"].unique()).value_counts(normalize=True)
    assert flagged.get("MULE", 0) > 0.5


@pytest.mark.parametrize("max_transactions", [1_000, 8])
def test_distributed_tracer_matches_online_engine(spark, lake, max_transactions):
    from rastro.spark.jobs import run_trace_batch

    settings, _ = lake
    params = TrackingParams(max_transactions=max_transactions)
    run_trace_batch(spark, settings, params)

    ledger, claims = load_ledger(settings), load_claims(settings)
    terminal = load_terminal_accounts(settings)
    edges = read_pandas(settings, "gold", "trace_edges")
    recs = read_pandas(settings, "gold", "infraction_recommendations")
    summary = read_pandas(settings, "gold", "trace_summary").set_index(["claim_id", "rule"])
    graphs = read_pandas(settings, "gold", "trace_graphs").set_index("claim_id")

    assert claims
    for claim in claims:
        online = trace_claim(ledger, claim, params, terminal=terminal)
        spark_edges = edges[edges.claim_id == claim.claim_id]
        assert {(e.transfer.e2e_id, e.hop) for e in online.graph.edges} == set(
            spark_edges[["e2e_id", "hop"]].itertuples(index=False, name=None)
        )
        assert bool(graphs.loc[claim.claim_id, "truncated"]) == online.graph.truncated
        for rule in AllocationRule:
            expected = [
                (r.rank, r.account, r.hop, r.action.value, r.amount_cents)
                for r in online.recommendations(rule)
            ]
            got = recs[(recs.claim_id == claim.claim_id) & (recs.rule == rule.value)].sort_values(
                "rank"
            )
            assert expected == [
                (int(rank), acc, int(hop), action, int(cents))
                for rank, acc, hop, action, cents in got[
                    ["rank", "account", "hop", "action", "amount_cents"]
                ].itertuples(index=False, name=None)
            ]
            allocation = online.allocations[rule]
            row = summary.loc[(claim.claim_id, rule.value)]
            assert int(row.exited_cents) == allocation.exited_cents
            assert int(row.absorbed_cents) == allocation.total_absorbed_cents
            assert int(row.gap_cents) == 0
