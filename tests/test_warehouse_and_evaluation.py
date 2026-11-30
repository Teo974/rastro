"""Quality gates, DuckDB marts, the evaluation harness and the README charts."""

from __future__ import annotations

import shutil
import xml.etree.ElementTree as ET
from dataclasses import replace

import pytest

from rastro.domain import AllocationRule, TrackingParams
from rastro.evaluate import Evaluator, evaluate, render_markdown
from rastro.ledger import Ledger
from rastro.simulator import SimulationConfig, simulate


@pytest.mark.spark
def test_quality_gates_pass_then_catch_a_duplicate(spark, lake, tmp_path):
    from rastro.lakeio import read_pandas
    from rastro.warehouse import run_quality_checks

    settings, _ = lake
    assert all(r.passed for r in run_quality_checks(settings))

    # Corrupt a copy of the lake: the same transfer delivered twice into silver.
    broken = replace(settings, data_dir=tmp_path / "broken")
    shutil.copytree(settings.data_dir, broken.data_dir)
    silver = read_pandas(broken, "silver", "pix_transactions")
    dupe_dir = (
        tmp_path / "broken" / "lake" / "silver" / "pix_transactions" / "business_date=2099-01-01"
    )
    dupe_dir.mkdir(parents=True)
    silver.head(1).drop(columns=["business_date"]).to_parquet(dupe_dir / "dupe.parquet")
    failed = {r.name for r in run_quality_checks(broken) if not r.passed}
    assert "e2e_id_unique" in failed


@pytest.mark.spark
def test_marts_answer_business_questions(spark, lake):
    from rastro.spark.jobs import run_trace_batch
    from rastro.warehouse import build_marts, query

    settings, _ = lake
    run_trace_batch(spark, settings, TrackingParams())
    counts = build_marts(settings)
    assert counts["marts.fct_med_claim"] > 0
    rules = dict(query(settings, "SELECT rule, blockable_share FROM marts.med_rule_comparison"))
    assert set(rules) == {r.value for r in AllocationRule}
    assert rules["poison"] >= max(v for k, v in rules.items() if k != "poison")
    night = query(settings, "SELECT min(night_share), max(night_share) FROM marts.pix_daily")[0]
    assert 0 < night[0] <= night[1] < 0.5


@pytest.fixture(scope="module")
def report():
    world = simulate(
        SimulationConfig(seed=5, days=2, people=4_000, merchants=80, mules=400, collectors=12,
                         fraud_cases=80)
    )  # fmt: skip
    evaluator = Evaluator(
        Ledger(world.transfers, world.opening_balances),
        world.claims,
        world.role_of,
        world.terminal_accounts,
    )
    return evaluate(evaluator)


def test_following_the_money_beats_the_first_hop(report):
    by_name = {o.strategy: o for o in report.strategies}
    med1 = by_name["MED 1.0 (first account only)"]
    libr = by_name["MED 2.0 + libr"]
    poison = by_name["MED 2.0 + poison"]
    assert libr.recovery_rate > med1.recovery_rate
    assert poison.collateral_rate > 10 * libr.collateral_rate  # poison freezes innocents
    assert all(o.recovered_cents <= o.claimed_cents for o in report.strategies)


def test_staler_ledgers_never_recover_more(report):
    rates = [o.recovery_rate for _, _, o in report.freshness]
    assert rates == sorted(rates, reverse=True)
    assert render_markdown(report, {"claims": 1, "transfers": 1, "days": 2, "seed": 5})


def test_charts_are_well_formed_svg(report, tmp_path):
    from rastro.charts import write_charts

    for path in write_charts(report, tmp_path):
        root = ET.parse(path).getroot()
        assert root.tag.endswith("svg")
        assert root.get("role") == "img"
