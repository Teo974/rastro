"""Property-based tests: invariants that must hold for *any* ledger."""

from __future__ import annotations

import os

from hypothesis import HealthCheck, given, settings
from hypothesis import strategies as st

from rastro.domain import AllocationRule, TrackingParams, Transfer
from rastro.ledger import Ledger
from rastro.tracing import build_tracking_graph, trace_transfer

ACCOUNTS = ["V", "A", "B", "C", "D", "E", "F"]


@st.composite
def worlds(draw: st.DrawFn) -> tuple[Ledger, Transfer, list[Transfer]]:
    opening = {a: draw(st.integers(0, 50_000)) for a in ACCOUNTS}
    opening["V"] = draw(st.integers(1_000, 200_000))
    root_amount = draw(st.integers(100, opening["V"]))
    balances = dict(opening)
    balances["V"] -= root_amount
    balances["A"] += root_amount
    # "D..." sorts before "E...": at equal timestamps, ledger order == generation order,
    # so the generated ledger never overdraws.
    root = Transfer(0, "D-root", "V", "A", root_amount)
    transfers = [root]
    ts = 0
    for i in range(draw(st.integers(0, 40))):
        ts += draw(st.sampled_from([0, 1, 1, 2, 5, 30, 120])) * 1_000_000  # ties included
        payer = draw(st.sampled_from(ACCOUNTS))
        payee = draw(st.sampled_from([a for a in ACCOUNTS if a != payer]))
        if balances[payer] < 1:
            continue
        amount = draw(st.integers(1, balances[payer]))
        balances[payer] -= amount
        balances[payee] += amount
        transfers.append(Transfer(ts, f"E{i:04d}", payer, payee, amount))
    return Ledger(transfers, opening), root, transfers


params_strategy = st.builds(
    TrackingParams,
    max_hops=st.integers(1, 6),
    hop_window_s=st.integers(1, 200),
    min_transaction_amount_cents=st.integers(1, 2_000),
    max_transactions=st.integers(1, 60),
)

SETTINGS = settings(
    max_examples=int(os.environ.get("RASTRO_HYPOTHESIS_EXAMPLES", "300")),
    deadline=None,
    suppress_health_check=[HealthCheck.too_slow],
)


@SETTINGS
@given(world=worlds(), params=params_strategy, terminal=st.sets(st.sampled_from(ACCOUNTS[1:])))
def test_allocation_invariants(world, params, terminal):
    ledger, root, transfers = world
    as_of = transfers[-1].ts_us
    result = trace_transfer(ledger, root, params, as_of_us=as_of, terminal=frozenset(terminal))
    poison = result.allocations[AllocationRule.POISON]
    for rule, allocation in result.allocations.items():
        assert allocation.gap_cents == 0  # complete data: every outflow is funded
        for account, cents in allocation.traced_cents.items():
            assert 0 < cents <= allocation.balance_cents[account]
            assert cents <= poison.traced_cents.get(account, 0)  # poison dominates
        for account, balance in allocation.balance_cents.items():
            assert balance == ledger.balance_at(account, as_of)
        if rule.conserves_value:
            assert allocation.conservation_error() == 0
            assert all(c <= root.amount_cents for c in allocation.traced_cents.values())
        assert "V" not in allocation.traced_cents


@SETTINGS
@given(world=worlds(), params=params_strategy)
def test_graph_is_monotone_in_its_parameters(world, params):
    """Without the MaxTransactions cut, loosening a parameter never loses a transfer."""
    ledger, root, transfers = world
    as_of = transfers[-1].ts_us
    base = TrackingParams(
        params.max_hops, params.hop_window_s, params.min_transaction_amount_cents, 10_000
    )

    def edges(p: TrackingParams) -> set[str]:
        g = build_tracking_graph(ledger, root, p, as_of_us=as_of)
        return {e.transfer.e2e_id for e in g.edges}

    reference = edges(base)
    looser = [
        TrackingParams(
            base.max_hops + 1, base.hop_window_s, base.min_transaction_amount_cents, 10_000
        ),
        TrackingParams(
            base.max_hops, base.hop_window_s * 2, base.min_transaction_amount_cents, 10_000
        ),
        TrackingParams(
            base.max_hops, base.hop_window_s, max(1, base.min_transaction_amount_cents // 2), 10_000
        ),
    ]
    for p in looser:
        assert reference <= edges(p)


@SETTINGS
@given(world=worlds(), params=params_strategy)
def test_graph_respects_its_budget_and_time(world, params):
    ledger, root, transfers = world
    as_of = transfers[-1].ts_us
    g = build_tracking_graph(ledger, root, params, as_of_us=as_of)
    assert len(g.edges) <= params.max_transactions
    assert g.depth <= params.max_hops
    assert all(e.transfer.ts_us <= as_of for e in g.edges)
    assert len({e.transfer.e2e_id for e in g.edges}) == len(g.edges)
