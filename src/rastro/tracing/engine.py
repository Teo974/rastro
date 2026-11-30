"""Online tracer: one claim in, ranked infraction notifications out."""

from __future__ import annotations

from collections.abc import Iterable
from collections.abc import Set as AbstractSet

from rastro.domain import AllocationRule, Claim, TraceResult, TrackingParams, Transfer
from rastro.ledger import Ledger
from rastro.tracing.allocation import allocate
from rastro.tracing.graph import build_tracking_graph

DEFAULT_RULES: tuple[AllocationRule, ...] = tuple(AllocationRule)


def replay_inputs(
    ledger: Ledger,
    root: Transfer,
    tracked: AbstractSet[str],
    terminal: AbstractSet[str],
    as_of_us: int,
) -> tuple[list[Transfer], dict[str, int]]:
    """Ledger slice and opening balances the allocation kernel needs.

    Only non-terminal accounts are replayed: a VASP or a payment facilitator
    moves millions of unrelated transfers and is treated as an absorbing sink.
    """
    replayed = tracked - terminal
    events = [root]
    events.extend(
        t for t in ledger.events_touching(replayed, root.key, as_of_us) if t.e2e_id != root.e2e_id
    )
    opening = {account: ledger.balance_before(account, root.key) for account in replayed}
    return events, opening


def trace_transfer(
    ledger: Ledger,
    root: Transfer,
    params: TrackingParams,
    *,
    as_of_us: int,
    rules: Iterable[AllocationRule] = DEFAULT_RULES,
    terminal: AbstractSet[str] = frozenset(),
    claim_id: str = "",
) -> TraceResult:
    graph = build_tracking_graph(ledger, root, params, as_of_us=as_of_us, terminal=terminal)
    tracked = frozenset(graph.account_hops)
    events, opening = replay_inputs(ledger, root, tracked, terminal, as_of_us)
    allocations = {
        rule: allocate(root, tracked, events, opening, rule, terminal=terminal) for rule in rules
    }
    return TraceResult(claim_id=claim_id, graph=graph, allocations=allocations)


def trace_claim(
    ledger: Ledger,
    claim: Claim,
    params: TrackingParams,
    *,
    rules: Iterable[AllocationRule] = DEFAULT_RULES,
    terminal: AbstractSet[str] = frozenset(),
    as_of_us: int | None = None,
) -> TraceResult:
    """Trace a MED claim with the ledger as known at ``as_of_us`` (default: when it
    was reported)."""
    root = ledger.get(claim.root_e2e_id)
    horizon = claim.reported_us if as_of_us is None else as_of_us
    return trace_transfer(
        ledger,
        root,
        params,
        as_of_us=horizon,
        rules=rules,
        terminal=terminal,
        claim_id=claim.claim_id,
    )
