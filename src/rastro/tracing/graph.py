"""Tracking-graph construction: which transfers carried the stolen money?

Formally, transfers are the vertices of a *line graph*: transfer ``e'`` links to
transfer ``e`` when the money ``e'`` brought into an account may have left in
``e``::

    e'.payee == e.payer                      (same account)
    e'.key   <  e.key                        (strictly later in ledger order)
    e.ts     <= e'.ts + HopWindow            (bounded waiting time)
    e.amount >= MinTransactionAmount
    e.payee  != victim

The tracking graph is the breadth-first closure of the root transfer in that line
graph, cut at ``MaxHops`` layers and ``MaxTransactions`` transfers. Each transfer
keeps the smallest hop at which it is reachable.

In temporal-graph terms these are *Delta-restless temporal walks* (Casteigts et al.,
Algorithmica 2021). Walks, unlike simple paths, may revisit an account, which is
exactly how layering schemes loop money through the same mules. Finding restless
*paths* is NP-hard; the walk version is a BFS, linear in the transfers scanned.
"""

from __future__ import annotations

from collections.abc import Set as AbstractSet

from rastro.domain import TraceEdge, TrackingGraph, TrackingParams, Transfer
from rastro.ledger import Ledger


def build_tracking_graph(
    ledger: Ledger,
    root: Transfer,
    params: TrackingParams,
    *,
    as_of_us: int,
    terminal: AbstractSet[str] = frozenset(),
) -> TrackingGraph:
    """Expand the root transfer layer by layer.

    ``as_of_us`` is the visibility horizon: transfers settled after it are not
    known yet. ``terminal`` accounts (cash-out rails such as VASPs) are reached
    but never expanded - their downstream flows are commingled with everyone else's.

    Determinism: candidates of a layer are admitted in ledger order, so when the
    ``MaxTransactions`` budget runs out the earliest transfers win and the graph
    is marked ``truncated``. The Spark implementation follows the same rule.
    """
    if root.ts_us > as_of_us:
        raise ValueError("the root transfer is not visible at as_of")

    victim = root.payer
    window_us = params.hop_window_us
    min_amount = params.min_transaction_amount_cents

    edges: list[TraceEdge] = [TraceEdge(1, root)]
    discovered: set[str] = {root.e2e_id}
    frontier: list[Transfer] = [root]
    truncated = False
    hop = 1

    while frontier and hop < params.max_hops:
        candidates: dict[str, Transfer] = {}
        for incoming in frontier:
            account = incoming.payee
            if account in terminal:
                continue
            horizon = min(incoming.ts_us + window_us, as_of_us)
            for out in ledger.outgoing_after(account, incoming.key, horizon):
                if (
                    out.amount_cents < min_amount
                    or out.payee == victim
                    or out.e2e_id in discovered
                    or out.e2e_id in candidates
                ):
                    continue
                candidates[out.e2e_id] = out
        if not candidates:
            break

        hop += 1
        layer = sorted(candidates.values())
        room = params.max_transactions - len(edges)
        if len(layer) > room:
            layer = layer[:room]
            truncated = True
        edges.extend(TraceEdge(hop, t) for t in layer)
        discovered.update(t.e2e_id for t in layer)
        if truncated:
            break
        frontier = layer

    account_hops: dict[str, int] = {}
    for edge in edges:  # edges are in hop order, so the first hit is the minimum
        account_hops.setdefault(edge.transfer.payee, edge.hop)

    return TrackingGraph(
        root=root,
        params=params,
        as_of_us=as_of_us,
        edges=tuple(edges),
        truncated=truncated,
        account_hops=account_hops,
    )
