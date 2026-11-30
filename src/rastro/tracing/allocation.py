"""Allocation kernel: how much of the stolen value is in each account *now*?

The tracking graph says *which* accounts the money may have reached. This module
replays, in ledger order, every transfer touching those accounts - including
clean money coming in and going out - and keeps, per account, the balance and
the tainted part of it under one of the :class:`~rastro.domain.AllocationRule`.

Invariants (checked by property-based tests):

* ``0 <= traced[a] <= balance[a]`` for every tracked account;
* value-conserving rules lose no centavo::

      root = sum(traced) + sum(absorbed) + exited + returned

* POISON dominates every other rule account by account.

The kernel is plain Python on purpose: the Spark job calls this exact function
inside ``applyInPandas``, so online and batch results cannot drift apart.
"""

from __future__ import annotations

from collections import defaultdict, deque
from collections.abc import Callable, Iterable, Mapping
from collections.abc import Set as AbstractSet
from typing import Protocol

from rastro.domain import Allocation, AllocationRule, Transfer


class _Account(Protocol):
    balance: int

    @property
    def tainted(self) -> int: ...

    def deposit(self, amount: int, tainted: int) -> None: ...

    def withdraw(self, amount: int) -> int:
        """Debit ``amount`` (``<= balance``) and return its tainted part."""
        ...

    def cover(self, amount: int) -> None:
        """Book clean money of unknown origin so the next withdrawal is feasible."""
        ...


class _ProRata:
    """Haircut: an outflow carries ``amount * tainted / balance`` (floored).

    Flooring keeps the remainder at the sender, so conservation is exact in
    integer centavos with no rounding pass at the end.
    """

    __slots__ = ("_tainted", "balance")

    def __init__(self, opening: int) -> None:
        self.balance = opening
        self._tainted = 0

    @property
    def tainted(self) -> int:
        return self._tainted

    def deposit(self, amount: int, tainted: int) -> None:
        self.balance += amount
        self._tainted += tainted

    def withdraw(self, amount: int) -> int:
        out = amount * self._tainted // self.balance if self._tainted else 0
        self._tainted -= out
        self.balance -= amount
        return out

    def cover(self, amount: int) -> None:
        self.balance += amount


class _Libr:
    """Clean money leaves first; taint shrinks only when the balance dips below it."""

    __slots__ = ("_tainted", "balance")

    def __init__(self, opening: int) -> None:
        self.balance = opening
        self._tainted = 0

    @property
    def tainted(self) -> int:
        return self._tainted

    def deposit(self, amount: int, tainted: int) -> None:
        self.balance += amount
        self._tainted += tainted

    def withdraw(self, amount: int) -> int:
        clean = self.balance - self._tainted
        out = amount - clean if amount > clean else 0
        self._tainted -= out
        self.balance -= amount
        return out

    def cover(self, amount: int) -> None:
        self.balance += amount


class _Poison:
    """Once touched by stolen value, everything in or out of the account is tainted."""

    __slots__ = ("_poisoned", "balance")

    def __init__(self, opening: int) -> None:
        self.balance = opening
        self._poisoned = False

    @property
    def tainted(self) -> int:
        return self.balance if self._poisoned else 0

    def deposit(self, amount: int, tainted: int) -> None:
        self.balance += amount
        if tainted:
            self._poisoned = True

    def withdraw(self, amount: int) -> int:
        self.balance -= amount
        return amount if self._poisoned else 0

    def cover(self, amount: int) -> None:
        self.balance += amount


class _Lots:
    """FIFO or LIFO over lots ``[amount, is_tainted]``; adjacent lots of the same
    kind are merged, so the deque stays as short as the number of clean/tainted
    alternations. A partially tainted deposit is booked clean part first."""

    __slots__ = ("_lifo", "_lots", "_tainted", "balance")

    def __init__(self, opening: int, *, lifo: bool) -> None:
        self.balance = opening
        self._tainted = 0
        self._lifo = lifo
        self._lots: deque[list[int]] = deque([[opening, 0]] if opening > 0 else [])

    @property
    def tainted(self) -> int:
        return self._tainted

    def _append(self, amount: int, flag: int) -> None:
        if amount <= 0:
            return
        if self._lots and self._lots[-1][1] == flag:
            self._lots[-1][0] += amount
        else:
            self._lots.append([amount, flag])

    def deposit(self, amount: int, tainted: int) -> None:
        self._append(amount - tainted, 0)
        self._append(tainted, 1)
        self.balance += amount
        self._tainted += tainted

    def withdraw(self, amount: int) -> int:
        lots = self._lots
        remaining = amount
        out = 0
        while remaining:
            lot = lots[-1] if self._lifo else lots[0]
            take = lot[0] if lot[0] < remaining else remaining
            if lot[1]:
                out += take
            lot[0] -= take
            remaining -= take
            if lot[0] == 0:
                if self._lifo:
                    lots.pop()
                else:
                    lots.popleft()
        self.balance -= amount
        self._tainted -= out
        return out

    def cover(self, amount: int) -> None:
        # Put the missing money where the next withdrawal will take it from.
        if self._lifo:
            self._append(amount, 0)
        else:
            self._lots.appendleft([amount, 0])
        self.balance += amount


_FACTORIES: dict[AllocationRule, Callable[[int], _Account]] = {
    AllocationRule.PRO_RATA: _ProRata,
    AllocationRule.LIBR: _Libr,
    AllocationRule.POISON: _Poison,
    AllocationRule.FIFO: lambda opening: _Lots(opening, lifo=False),
    AllocationRule.LIFO: lambda opening: _Lots(opening, lifo=True),
}


def allocate(
    root: Transfer,
    tracked: AbstractSet[str],
    events: Iterable[Transfer],
    opening: Mapping[str, int],
    rule: AllocationRule,
    *,
    terminal: AbstractSet[str] = frozenset(),
) -> Allocation:
    """Replay ``events`` (ledger order, starting with ``root``) under ``rule``.

    ``tracked``  accounts reached by the tracking graph (never the victim);
    ``opening``  balance of each non-terminal tracked account just before the root;
    ``terminal`` tracked accounts that absorb value without being replayed.
    """
    factory = _FACTORIES[rule]
    exited = returned = gap = 0
    states: dict[str, _Account] = {}
    for account in tracked - terminal:
        start = opening.get(account, 0)
        if start < 0:  # an overdrawn snapshot is a data gap, not money we can attribute
            gap -= start
            start = 0
        states[account] = factory(start)
    absorbing = tracked & terminal
    absorbed: defaultdict[str, int] = defaultdict(int)
    victim = root.payer

    for t in events:
        if t.e2e_id == root.e2e_id:
            tainted = t.amount_cents
        else:
            src = states.get(t.payer)
            if src is None:
                tainted = 0
            else:
                if t.amount_cents > src.balance:
                    missing = t.amount_cents - src.balance
                    gap += missing
                    src.cover(missing)
                tainted = src.withdraw(t.amount_cents)

        dst = states.get(t.payee)
        if dst is not None:
            dst.deposit(t.amount_cents, tainted)
        elif tainted:
            if t.payee in absorbing:
                absorbed[t.payee] += tainted
            elif t.payee == victim:
                returned += tainted
            else:
                exited += tainted

    return Allocation(
        rule=rule,
        root_amount_cents=root.amount_cents,
        traced_cents={a: s.tainted for a, s in states.items() if s.tainted > 0},
        balance_cents={a: s.balance for a, s in states.items()},
        absorbed_cents=dict(absorbed),
        exited_cents=exited,
        returned_cents=returned,
        gap_cents=gap,
    )
