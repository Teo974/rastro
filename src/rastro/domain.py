"""Domain model shared by the simulator, the tracing engine and the Spark jobs.

Two representation choices run through the whole code base:

* **Money is an integer number of centavos** (``int`` in Python, ``BIGINT`` in
  Spark and SQL). Pix amounts travel as decimal strings (``"1500.00"``) and are
  converted exactly once, in the silver layer. No float ever touches a balance,
  so the Python engine and the Spark jobs agree to the centavo.
* **Time is an integer number of microseconds since the Unix epoch (UTC)**. It
  matches Spark's ``unix_micros`` and keeps ordering comparisons exact and cheap.

The ledger order is total: transfers are ordered by ``(ts_us, e2e_id)``; the
end-to-end id breaks ties between transfers settled in the same microsecond.
"""

from __future__ import annotations

import re
from collections.abc import Mapping
from dataclasses import dataclass, field
from datetime import UTC, datetime
from enum import StrEnum
from typing import NamedTuple

US_PER_SECOND = 1_000_000

# Pix end-to-end id: "E" + payer ISPB (8 digits) + yyyyMMddHHmm (UTC) + 11 alphanumerics.
E2E_ID_PATTERN = r"^E[0-9]{8}[0-9]{12}[A-Za-z0-9]{11}$"
_E2E_RE = re.compile(E2E_ID_PATTERN)


class AllocationRule(StrEnum):
    """How the stolen value is attributed when it mixes with other money.

    * ``POISON``   - any account that ever receives stolen value is entirely
      tainted. Upper bound, does not conserve value (it freezes innocent money).
    * ``PRO_RATA`` - "haircut": every outflow carries the tainted share of the
      balance it leaves from.
    * ``FIFO``     - first in, first out (the rule in *Clayton's Case*, 1816).
    * ``LIFO``     - last in, first out: the newest money leaves first.
    * ``LIBR``     - lowest intermediate balance rule: the account holder is
      presumed to spend their own money first, so the traceable amount can only
      shrink when the balance dips below it (*Re Hallett's Estate*, 1880).
    """

    POISON = "poison"
    PRO_RATA = "pro_rata"
    FIFO = "fifo"
    LIFO = "lifo"
    LIBR = "libr"

    @property
    def conserves_value(self) -> bool:
        return self is not AllocationRule.POISON


class Action(StrEnum):
    """What the PSP is asked to do for a recommended account."""

    BLOCK = "BLOCK"  # cautionary block (bloqueio cautelar) via an infraction notification
    ESCALATE = "ESCALATE"  # value reached a cash-out rail (e.g. a VASP); needs off-Pix action


class Transfer(NamedTuple):
    """A settled Pix transfer. Field order makes tuples sort in ledger order."""

    ts_us: int
    e2e_id: str
    payer: str
    payee: str
    amount_cents: int

    @property
    def key(self) -> tuple[int, str]:
        return (self.ts_us, self.e2e_id)


@dataclass(frozen=True, slots=True)
class TrackingParams:
    """Parameters of a MED 2.0 tracking graph.

    Names mirror the four parameters the Banco Central documents for the DICT
    tracking graph: ``MaxHops`` (depth), ``HopWindow`` (time between money
    entering an account and leaving it), ``MinTransactionAmount`` and
    ``MaxTransactions``. The root transaction counts as hop 1.
    """

    max_hops: int = 5
    hop_window_s: int = 30 * 60
    min_transaction_amount_cents: int = 1_000
    max_transactions: int = 1_000

    def __post_init__(self) -> None:
        if self.max_hops < 1:
            raise ValueError("max_hops must be >= 1")
        if self.hop_window_s <= 0:
            raise ValueError("hop_window_s must be > 0")
        if self.min_transaction_amount_cents < 1:
            raise ValueError("min_transaction_amount_cents must be >= 1")
        if self.max_transactions < 1:
            raise ValueError("max_transactions must be >= 1")

    @property
    def hop_window_us(self) -> int:
        return self.hop_window_s * US_PER_SECOND


@dataclass(frozen=True, slots=True)
class Claim:
    """A MED claim: the victim contests the root transaction."""

    claim_id: str
    root_e2e_id: str
    reported_us: int
    claimed_amount_cents: int


class TraceEdge(NamedTuple):
    hop: int
    transfer: Transfer


@dataclass(frozen=True, slots=True)
class TrackingGraph:
    """Transfers reachable from the root under the tracking parameters."""

    root: Transfer
    params: TrackingParams
    as_of_us: int
    edges: tuple[TraceEdge, ...]
    truncated: bool
    account_hops: Mapping[str, int]

    @property
    def victim(self) -> str:
        return self.root.payer

    @property
    def depth(self) -> int:
        return max(edge.hop for edge in self.edges)


@dataclass(frozen=True, slots=True)
class Allocation:
    """Where the stolen value sits at ``as_of`` according to one rule."""

    rule: AllocationRule
    root_amount_cents: int
    traced_cents: Mapping[str, int]  # tainted value still held by tracked accounts (> 0 only)
    balance_cents: Mapping[str, int]  # balance of every tracked non-terminal account
    absorbed_cents: Mapping[str, int]  # tainted value that reached terminal (cash-out) accounts
    exited_cents: int  # tainted value paid to accounts outside the tracking graph
    returned_cents: int  # tainted value paid back to the victim
    gap_cents: int  # outflows not covered by the ledger slice (0 when data is complete)

    @property
    def total_traced_cents(self) -> int:
        return sum(self.traced_cents.values())

    @property
    def total_absorbed_cents(self) -> int:
        return sum(self.absorbed_cents.values())

    def conservation_error(self) -> int:
        """Zero for value-conserving rules when the ledger slice is complete."""
        accounted = (
            self.total_traced_cents
            + self.total_absorbed_cents
            + self.exited_cents
            + self.returned_cents
        )
        return self.root_amount_cents - accounted


@dataclass(frozen=True, slots=True)
class Recommendation:
    """One infraction notification the PSP should send (or an escalation)."""

    rank: int
    account: str
    hop: int
    action: Action
    amount_cents: int
    balance_cents: int | None


@dataclass(frozen=True, slots=True)
class TraceResult:
    claim_id: str
    graph: TrackingGraph
    allocations: Mapping[AllocationRule, Allocation] = field(default_factory=dict)

    def recommendations(
        self, rule: AllocationRule, *, min_amount_cents: int = 1
    ) -> list[Recommendation]:
        """Block where the value is, largest amounts first, then shallowest hop."""
        allocation = self.allocations[rule]
        hops = self.graph.account_hops
        rows: list[tuple[int, int, str, Action, int | None]] = []
        for account, cents in allocation.traced_cents.items():
            rows.append(
                (cents, hops[account], account, Action.BLOCK, allocation.balance_cents[account])
            )
        for account, cents in allocation.absorbed_cents.items():
            rows.append((cents, hops[account], account, Action.ESCALATE, None))
        rows = [r for r in rows if r[0] >= min_amount_cents]
        rows.sort(key=lambda r: (-r[0], r[1], r[2]))
        return [
            Recommendation(rank, account, hop, action, cents, balance)
            for rank, (cents, hop, account, action, balance) in enumerate(rows, start=1)
        ]


# --------------------------------------------------------------------------- helpers


def is_valid_e2e_id(value: str) -> bool:
    return bool(_E2E_RE.match(value))


def to_us(moment: datetime) -> int:
    if moment.tzinfo is None:
        raise ValueError("naive datetimes are ambiguous; pass an aware datetime")
    delta = moment - datetime(1970, 1, 1, tzinfo=UTC)
    return (delta.days * 86_400 + delta.seconds) * US_PER_SECOND + delta.microseconds


def from_us(ts_us: int) -> datetime:
    seconds, micros = divmod(ts_us, US_PER_SECOND)
    return datetime.fromtimestamp(seconds, tz=UTC).replace(microsecond=micros)


def parse_timestamp(value: str) -> int:
    """ISO-8601 (``2026-11-02T14:03:22.123456Z``) to epoch microseconds."""
    return to_us(datetime.fromisoformat(value.replace("Z", "+00:00")))


def format_timestamp(ts_us: int) -> str:
    return from_us(ts_us).isoformat(timespec="microseconds").replace("+00:00", "Z")


_DURATION_RE = re.compile(r"^\s*(\d+)\s*([smhd])\s*$")
_DURATION_UNITS = {"s": 1, "m": 60, "h": 3_600, "d": 86_400}


def parse_duration(value: str) -> int:
    """``"90s"``, ``"30m"``, ``"2h"``, ``"1d"`` to seconds."""
    match = _DURATION_RE.match(value)
    if not match:
        raise ValueError(f"invalid duration {value!r}; use e.g. 90s, 30m, 2h or 1d")
    return int(match.group(1)) * _DURATION_UNITS[match.group(2)]


def format_duration_us(us: int) -> str:
    """``5 s``, ``5 min``, ``6 h``: the coarsest unit that keeps an integer."""
    seconds = us / US_PER_SECOND
    if seconds < 60:
        return f"{seconds:.0f} s"
    if seconds < 3_600:
        return f"{seconds / 60:.0f} min"
    return f"{seconds / 3_600:.0f} h"


def cents_from_decimal_string(value: str) -> int:
    """Exact conversion of a Pix amount string (``"1500.5"``, ``"12.34"``) to centavos."""
    text = value.strip()
    if not re.fullmatch(r"\d{1,13}(\.\d{1,2})?", text):
        raise ValueError(f"invalid amount {value!r}")
    units, _, frac = text.partition(".")
    return int(units) * 100 + int((frac + "00")[:2])


def decimal_string_from_cents(cents: int) -> str:
    return f"{cents // 100}.{cents % 100:02d}"


def format_brl(cents: int) -> str:
    """Brazilian formatting: ``R$ 12.345,67``."""
    sign = "-" if cents < 0 else ""
    units, frac = divmod(abs(cents), 100)
    return f"{sign}R$ {units:,}".replace(",", ".") + f",{frac:02d}"
