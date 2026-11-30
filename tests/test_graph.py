from __future__ import annotations

import pytest

from rastro.domain import TrackingParams, Transfer
from rastro.ledger import Ledger
from rastro.tracing import build_tracking_graph
from tests.helpers import MIN, tx

WIDE = TrackingParams(max_hops=10, hop_window_s=3_600, min_transaction_amount_cents=100)


def graph(transfers: list[Transfer], root: Transfer, params: TrackingParams = WIDE, **kw):
    ledger = Ledger(transfers, {"V": 1_000_000})
    as_of = kw.pop("as_of_us", max(t.ts_us for t in transfers))
    return build_tracking_graph(ledger, root, params, as_of_us=as_of, **kw)


def hops(g) -> dict[str, int]:
    return {e.transfer.e2e_id: e.hop for e in g.edges}


def test_chain_is_followed_layer_by_layer():
    root = tx(0, "V", "A", 1_000)
    ab, bc = tx(1, "A", "B", 900), tx(2, "B", "C", 800)
    g = graph([root, ab, bc], root)
    assert hops(g) == {root.e2e_id: 1, ab.e2e_id: 2, bc.e2e_id: 3}
    assert dict(g.account_hops) == {"A": 1, "B": 2, "C": 3}
    assert not g.truncated


def test_money_cannot_leave_before_it_arrives():
    earlier = tx(0, "A", "X", 500)
    root = tx(5, "V", "A", 1_000)
    g = graph([earlier, root], root)
    assert earlier.e2e_id not in hops(g)


def test_hop_window_bounds_the_waiting_time():
    root = tx(0, "V", "A", 1_000)
    fast, slow = tx(29, "A", "B", 400), tx(31, "A", "C", 400)
    g = graph([root, fast, slow], root, TrackingParams(hop_window_s=30 * 60))
    assert fast.e2e_id in hops(g)
    assert slow.e2e_id not in hops(g)


def test_window_is_inclusive_at_the_boundary():
    root = tx(0, "V", "A", 1_000)
    edge = tx(30, "A", "B", 400)
    assert edge.e2e_id in hops(graph([root, edge], root, TrackingParams(hop_window_s=30 * 60)))


def test_min_transaction_amount_filters_dust():
    root = tx(0, "V", "A", 1_000)
    dust, real = tx(1, "A", "B", 9.99), tx(2, "A", "C", 10)
    g = graph([root, dust, real], root, TrackingParams(min_transaction_amount_cents=1_000))
    assert dust.e2e_id not in hops(g) and real.e2e_id in hops(g)


def test_max_hops_counts_the_root_as_hop_one():
    chain = [tx(0, "V", "A", 1_000), tx(1, "A", "B", 900), tx(2, "B", "C", 800)]
    g = graph(chain, chain[0], TrackingParams(max_hops=2))
    assert set(hops(g).values()) == {1, 2}
    assert "C" not in g.account_hops


def test_same_timestamp_ties_are_broken_by_end_to_end_id():
    root = Transfer(10, "E-root", "V", "A", 100_000)
    before = Transfer(10, "E-aaaa", "A", "B", 50_000)  # sorts before the root
    after = Transfer(10, "E-zzzz", "A", "C", 50_000)  # sorts after the root
    g = graph([root, before, after], root)
    assert before.e2e_id not in hops(g)
    assert after.e2e_id in hops(g)


def test_max_transactions_keeps_the_earliest_and_flags_truncation():
    root = tx(0, "V", "A", 1_000)
    fan = [tx(1 + i, "A", f"M{i}", 50) for i in range(5)]
    g = graph([root, *fan], root, TrackingParams(max_transactions=3))
    assert g.truncated
    assert [e.transfer for e in g.edges] == [root, fan[0], fan[1]]


def test_walks_may_revisit_accounts_but_never_reuse_a_transfer():
    root = tx(0, "V", "A", 1_000)
    ab, ba, ac = tx(1, "A", "B", 900), tx(2, "B", "A", 800), tx(3, "A", "C", 700)
    g = graph([root, ab, ba, ac], root)
    assert hops(g) == {root.e2e_id: 1, ab.e2e_id: 2, ac.e2e_id: 2, ba.e2e_id: 3}
    assert g.account_hops["A"] == 1  # minimum hop, even though A is reached again


def test_transfers_back_to_the_victim_are_not_followed():
    root = tx(0, "V", "A", 1_000)
    refund = tx(1, "A", "V", 100)
    assert refund.e2e_id not in hops(graph([root, refund], root))


def test_terminal_accounts_are_reached_but_not_expanded():
    root = tx(0, "V", "A", 1_000)
    to_vasp, vasp_out = tx(1, "A", "VASP", 900), tx(2, "VASP", "Z", 900)
    g = graph([root, to_vasp, vasp_out], root, terminal={"VASP"})
    assert to_vasp.e2e_id in hops(g) and vasp_out.e2e_id not in hops(g)


def test_as_of_hides_the_future():
    root = tx(0, "V", "A", 1_000)
    later = tx(10, "A", "B", 500)
    g = graph([root, later], root, as_of_us=5 * MIN)
    assert later.e2e_id not in hops(g)
    with pytest.raises(ValueError):
        graph([root, later], later, as_of_us=5 * MIN)
