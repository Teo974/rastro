"""The worked example from docs/design.md: one R$ 1.000 theft, five answers."""

from __future__ import annotations

import pytest

from rastro.domain import AllocationRule, TrackingParams
from rastro.ledger import Ledger
from rastro.tracing import trace_transfer
from tests.helpers import tx

OPENING = {"V": 500_000, "A": 10_000, "B": 5_000, "C": 100_000, "X": 50_000}
ROOT = tx(1, "V", "A", 1_000)  # the stolen R$ 1.000
LEDGER = [
    ROOT,
    tx(2, "A", "B", 600),  # mule forwards to another mule
    tx(3, "X", "A", 200),  # clean money lands at the first mule
    tx(4, "A", "C", 400),  # the mule pays an (innocent) merchant
]


@pytest.fixture(scope="module")
def result():
    ledger = Ledger(LEDGER, OPENING)
    params = TrackingParams(hop_window_s=3_600, min_transaction_amount_cents=100)
    return trace_transfer(ledger, ROOT, params, as_of_us=LEDGER[-1].ts_us)


@pytest.mark.parametrize(
    ("rule", "expected"),
    [
        (AllocationRule.PRO_RATA, {"A": 19_481, "B": 54_545, "C": 25_974}),
        (AllocationRule.FIFO, {"A": 10_000, "B": 50_000, "C": 40_000}),
        (AllocationRule.LIFO, {"A": 20_000, "B": 60_000, "C": 20_000}),
        (AllocationRule.LIBR, {"A": 30_000, "B": 50_000, "C": 20_000}),
        (AllocationRule.POISON, {"A": 30_000, "B": 65_000, "C": 140_000}),
    ],
)
def test_worked_example(result, rule, expected):
    allocation = result.allocations[rule]
    assert dict(allocation.traced_cents) == expected
    assert dict(allocation.balance_cents) == {"A": 30_000, "B": 65_000, "C": 140_000}
    if rule.conserves_value:
        assert allocation.conservation_error() == 0


def test_recommendations_rank_by_amount_then_hop(result):
    recs = result.recommendations(AllocationRule.FIFO)
    assert [(r.rank, r.account, r.amount_cents) for r in recs] == [
        (1, "B", 50_000),
        (2, "C", 40_000),
        (3, "A", 10_000),
    ]
    assert {r.hop for r in recs} == {1, 2}


def test_value_leaving_the_graph_is_accounted_as_exited():
    root = tx(0, "V", "A", 1_000)
    ledger = Ledger([root, tx(90, "A", "Z", 700)], {"V": 200_000})  # outside the 30 min window
    result = trace_transfer(ledger, root, TrackingParams(), as_of_us=100 * 60_000_000)
    fifo = result.allocations[AllocationRule.FIFO]
    assert fifo.exited_cents == 70_000
    assert dict(fifo.traced_cents) == {"A": 30_000}
    assert fifo.conservation_error() == 0


def test_terminal_accounts_absorb_value():
    root = tx(0, "V", "A", 1_000)
    ledger = Ledger([root, tx(1, "A", "VASP", 950)], {"V": 200_000, "VASP": 10**9})
    result = trace_transfer(
        ledger, root, TrackingParams(), as_of_us=60_000_000 * 5, terminal={"VASP"}
    )
    lifo = result.allocations[AllocationRule.LIFO]
    assert dict(lifo.absorbed_cents) == {"VASP": 95_000}
    escalations = [r for r in result.recommendations(AllocationRule.LIFO) if r.action == "ESCALATE"]
    assert [(r.account, r.amount_cents) for r in escalations] == [("VASP", 95_000)]


def test_money_returned_to_the_victim_is_tracked_separately():
    root = tx(0, "V", "A", 1_000)
    ledger = Ledger([root, tx(1, "A", "V", 1_000)], {"V": 200_000})
    pro_rata = trace_transfer(ledger, root, TrackingParams(), as_of_us=10**9).allocations[
        AllocationRule.PRO_RATA
    ]
    assert pro_rata.returned_cents == 100_000
    assert pro_rata.conservation_error() == 0


def test_an_overdrawn_snapshot_is_reported_as_a_gap():
    """Bad upstream data (an account below zero before the root) must not break the
    invariants: the shortfall is surfaced as ``gap_cents``."""
    root = tx(1, "V", "A", 100)
    ledger = Ledger([tx(0, "A", "X", 30), root], {"V": 10_000, "A": 0})  # A overdraws first
    result = trace_transfer(ledger, root, TrackingParams(), as_of_us=root.ts_us)
    for allocation in result.allocations.values():
        assert allocation.gap_cents == 3_000
        assert allocation.traced_cents["A"] <= allocation.balance_cents["A"]
