"""In-memory, per-account index over settled transfers.

The tracer needs three questions answered fast:

1. which transfers left an account *after* a ledger position and before a horizon,
2. which transfers touched a set of accounts inside a time range,
3. what an account's balance was just before a ledger position.

Each account keeps its transfers in ledger order plus a running balance, so all
three are a binary search away (``O(log n)`` per account, no scans).
"""

from __future__ import annotations

import heapq
from array import array
from bisect import bisect_left, bisect_right
from collections import defaultdict
from collections.abc import Iterable, Iterator, Mapping
from operator import attrgetter, itemgetter
from typing import TYPE_CHECKING

from rastro.domain import Transfer

if TYPE_CHECKING:
    import pandas as pd

_KEY = itemgetter(0, 1)  # (ts_us, e2e_id) of a Transfer tuple
_TS = attrgetter("ts_us")

TRANSFER_COLUMNS = ["ts_us", "e2e_id", "payer", "payee", "amount_cents"]


class Ledger:
    __slots__ = ("_by_e2e", "_initial", "_out", "_running", "_touch")

    def __init__(
        self,
        transfers: Iterable[Transfer],
        initial_balances: Mapping[str, int] | None = None,
    ) -> None:
        by_e2e: dict[str, Transfer] = {}
        out: defaultdict[str, list[Transfer]] = defaultdict(list)
        touch: defaultdict[str, list[Transfer]] = defaultdict(list)
        for t in sorted(transfers):
            if t.e2e_id in by_e2e:
                raise ValueError(f"duplicate end-to-end id {t.e2e_id}")
            if t.payer == t.payee:
                raise ValueError(f"self-transfer {t.e2e_id}")
            by_e2e[t.e2e_id] = t
            out[t.payer].append(t)
            touch[t.payer].append(t)
            touch[t.payee].append(t)

        running: dict[str, array[int]] = {}
        for account, items in touch.items():
            acc = 0
            series = array("q")
            for t in items:
                acc += t.amount_cents if t.payee == account else -t.amount_cents
                series.append(acc)
            running[account] = series

        self._by_e2e = by_e2e
        self._out = dict(out)
        self._touch = dict(touch)
        self._running = running
        self._initial = dict(initial_balances or {})

    # ------------------------------------------------------------------ builders

    @classmethod
    def from_frame(
        cls, frame: pd.DataFrame, initial_balances: Mapping[str, int] | None = None
    ) -> Ledger:
        """Build from a DataFrame with ``ts_us, e2e_id, payer, payee, amount_cents``."""
        columns = frame[TRANSFER_COLUMNS]
        transfers = (
            Transfer(int(ts), str(e2e), str(payer), str(payee), int(cents))
            for ts, e2e, payer, payee, cents in columns.itertuples(index=False, name=None)
        )
        return cls(transfers, initial_balances)

    # ------------------------------------------------------------------ queries

    def __len__(self) -> int:
        return len(self._by_e2e)

    def __contains__(self, e2e_id: object) -> bool:
        return e2e_id in self._by_e2e

    def get(self, e2e_id: str) -> Transfer:
        return self._by_e2e[e2e_id]

    @property
    def accounts(self) -> set[str]:
        return set(self._touch) | set(self._initial)

    def initial_balance(self, account: str) -> int:
        return self._initial.get(account, 0)

    def outgoing_after(
        self, account: str, after: tuple[int, str], until_ts_us: int
    ) -> list[Transfer]:
        """Transfers paid by ``account`` strictly after ``after`` with ``ts <= until``."""
        items = self._out.get(account)
        if not items:
            return []
        lo = bisect_right(items, after, key=_KEY)
        hi = bisect_right(items, until_ts_us, lo=lo, key=_TS)
        return items[lo:hi]

    def events_touching(
        self, accounts: Iterable[str], start: tuple[int, str], until_ts_us: int
    ) -> Iterator[Transfer]:
        """Every transfer touching ``accounts`` with ``start <= key`` and ``ts <= until``,
        in ledger order and without duplicates."""
        slices: list[list[Transfer]] = []
        for account in accounts:
            items = self._touch.get(account)
            if not items:
                continue
            lo = bisect_left(items, start, key=_KEY)
            hi = bisect_right(items, until_ts_us, lo=lo, key=_TS)
            if lo < hi:
                slices.append(items[lo:hi])
        last = ""
        for t in heapq.merge(*slices):
            if t.e2e_id != last:
                last = t.e2e_id
                yield t

    def balance_before(self, account: str, position: tuple[int, str]) -> int:
        """Balance immediately before the ledger position ``(ts_us, e2e_id)``."""
        items = self._touch.get(account)
        base = self._initial.get(account, 0)
        if not items:
            return base
        i = bisect_left(items, position, key=_KEY)
        return base + (self._running[account][i - 1] if i else 0)

    def balance_at(self, account: str, ts_us: int) -> int:
        """Balance after every transfer with ``ts <= ts_us``."""
        items = self._touch.get(account)
        base = self._initial.get(account, 0)
        if not items:
            return base
        i = bisect_right(items, ts_us, key=_TS)
        return base + (self._running[account][i - 1] if i else 0)
