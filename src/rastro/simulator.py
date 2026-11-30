"""Synthetic Pix world: retail traffic, merchants, VASPs and mule networks.

Everything is a discrete-event simulation in ledger order, so no account ever
pays more than it holds. Fraud cases unfold *inside* the same loop as legitimate
traffic: a mule's forwarding decision is scheduled when the stolen money lands,
and executed later against whatever the account really holds at that moment.

Behaviours modelled after public reporting on Pix scams (see README):

* the first mule forwards within minutes; the money is split across layers;
* some mules wait hours before forwarding (to escape short tracing windows);
* some layers "structure" the money into many small transfers;
* mules keep a commission and also live their own (clean) financial lives;
* part of the money is spent at innocent merchants ("triangulation");
* the last layer cashes out through VASPs (crypto rails) or collector accounts;
* victims report minutes, hours or days later.

Ground truth (account roles, fraud transfers) is written separately and is
never visible to the pipeline - only to the evaluation.
"""

from __future__ import annotations

import heapq
import json
import random
import string
from collections.abc import Iterator
from dataclasses import asdict, dataclass, field
from datetime import UTC, datetime, timedelta
from pathlib import Path

import numpy as np

from rastro.domain import (
    US_PER_SECOND,
    Claim,
    Transfer,
    decimal_string_from_cents,
    format_timestamp,
    from_us,
    to_us,
)

HOUR_US = 3_600 * US_PER_SECOND
MINUTE_US = 60 * US_PER_SECOND
BRT_OFFSET_US = -3 * HOUR_US  # America/Sao_Paulo has no DST since 2019

# Fictional payment institutions (8-digit ISPB-like codes), with market share.
PSPS: tuple[tuple[str, str, float], ...] = (
    ("91000001", "Banco Aurora", 0.24),
    ("91000002", "Ipe Pagamentos", 0.18),
    ("91000003", "Jacaranda Bank", 0.16),
    ("91000004", "Caju Financeira", 0.14),
    ("91000005", "Banco Tucano", 0.12),
    ("91000006", "Sabia Digital", 0.08),
    ("91000007", "Arara Pay", 0.05),
    ("91000008", "Mandacaru Cred", 0.03),
)
# Mule and collector accounts concentrate where onboarding is fastest.
_MULE_PSP_WEIGHTS = (0.10, 0.10, 0.08, 0.07, 0.05, 0.25, 0.20, 0.15)

# Relative Pix intensity per hour of the day, Brasilia time.
_DIURNAL = np.array(
    [
        0.6,
        0.4,
        0.3,
        0.25,
        0.25,
        0.4,
        1.0,
        2.0,
        3.2,
        4.0,
        4.6,
        5.2,
        6.0,
        5.6,
        5.0,
        4.8,
        4.9,
        5.2,
        5.8,
        6.2,
        5.9,
        4.6,
        3.0,
        1.6,
    ]
)
_DIURNAL = _DIURNAL / _DIURNAL.sum()

ROLES = ("PERSON", "MERCHANT", "VASP", "MULE", "COLLECTOR")


@dataclass(frozen=True, slots=True)
class SimulationConfig:
    seed: int = 42
    start: datetime = datetime(2026, 11, 2, 3, 0, tzinfo=UTC)  # Monday 00:00 in Sao Paulo
    days: int = 3
    people: int = 20_000
    merchants: int = 400
    vasps: int = 4
    mules: int = 2_000
    collectors: int = 60
    fraud_cases: int = 320
    p2p_per_person_day: float = 1.2
    purchases_per_person_day: float = 1.0
    vasp_cash_in_per_person_day: float = 0.02
    duplicate_rate: float = 0.004
    malformed_rate: float = 0.001

    @classmethod
    def scaled(
        cls, people: int, *, days: int = 3, fraud_cases: int | None = None, seed: int = 42
    ) -> SimulationConfig:
        """A world with the default proportions (20,000 people: 400 merchants, 2,000 mules)."""
        return cls(
            seed=seed,
            days=days,
            people=people,
            merchants=max(40, people // 50),
            mules=max(100, people // 10),
            collectors=max(10, people // 333),
            fraud_cases=fraud_cases if fraud_cases is not None else max(30, people * 320 // 20_000),
        )

    @property
    def start_us(self) -> int:
        return to_us(self.start)

    @property
    def end_us(self) -> int:
        return to_us(self.start + timedelta(days=self.days))


@dataclass(frozen=True, slots=True)
class Account:
    account_id: str
    ispb: str
    holder_type: str  # PF (individual) / PJ (company)
    segment: str  # RETAIL / MERCHANT / VASP
    opened_at_us: int
    role: str  # ground truth only


@dataclass(slots=True)
class SimulationResult:
    config: SimulationConfig
    accounts: list[Account]
    opening_balances: dict[str, int]
    transfers: list[Transfer]
    claims: list[Claim]
    fraud_case_of: dict[str, int]  # e2e_id -> fraud case id (ground truth)
    case_of_claim: dict[str, int]
    stats: dict[str, int] = field(default_factory=dict)

    @property
    def ispb_of(self) -> dict[str, str]:
        return {a.account_id: a.ispb for a in self.accounts}

    @property
    def role_of(self) -> dict[str, str]:
        return {a.account_id: a.role for a in self.accounts}

    @property
    def terminal_accounts(self) -> frozenset[str]:
        return frozenset(a.account_id for a in self.accounts if a.segment == "VASP")


# ----------------------------------------------------------------------------- engine


class _World:
    """Mutable state of the discrete-event loop."""

    def __init__(self, cfg: SimulationConfig) -> None:
        self.cfg = cfg
        self.np = np.random.default_rng(cfg.seed)
        self.py = random.Random(cfg.seed)
        self.accounts: list[Account] = []
        self.balance: list[int] = []
        self.transfers: list[Transfer] = []
        self.fraud_case_of: dict[str, int] = {}
        self.used_e2e: set[str] = set()
        self.skipped = 0
        self.seq = 0
        self.ids: dict[str, list[int]] = {role: [] for role in ROLES}
        self._build_accounts()

    # -- accounts --------------------------------------------------------------

    def _build_accounts(self) -> None:
        cfg = self.cfg
        rng = self.np
        counts = {
            "PERSON": cfg.people,
            "MERCHANT": cfg.merchants,
            "VASP": cfg.vasps,
            "MULE": cfg.mules,
            "COLLECTOR": cfg.collectors,
        }
        total = sum(counts.values())
        numbers = rng.choice(9_000_000, size=total, replace=False) + 1_000_000
        psp_codes = [p[0] for p in PSPS]
        market = np.array([p[2] for p in PSPS])
        mule_market = np.array(_MULE_PSP_WEIGHTS)
        idx = 0
        for role, n in counts.items():
            weights = mule_market if role in ("MULE", "COLLECTOR") else market
            psps = rng.choice(len(PSPS), size=n, p=weights / weights.sum())
            if role in ("MULE", "COLLECTOR"):
                age_days = rng.integers(3, 120, size=n)  # recently opened accounts
            else:
                age_days = rng.integers(200, 4_000, size=n)
            for k in range(n):
                account = Account(
                    account_id=f"A{numbers[idx]:07d}",
                    ispb=psp_codes[psps[k]],
                    holder_type="PJ" if role in ("MERCHANT", "VASP") else "PF",
                    segment={"MERCHANT": "MERCHANT", "VASP": "VASP"}.get(role, "RETAIL"),
                    opened_at_us=cfg.start_us - int(age_days[k]) * 86_400 * US_PER_SECOND,
                    role=role,
                )
                self.ids[role].append(len(self.accounts))
                self.accounts.append(account)
                idx += 1

        def lognormal_cents(median_brl: float, sigma: float, n: int) -> np.ndarray:
            return np.round(rng.lognormal(np.log(median_brl * 100), sigma, n)).astype(np.int64)

        opening = np.zeros(len(self.accounts), dtype=np.int64)
        opening[self.ids["PERSON"]] = lognormal_cents(1_500, 1.1, cfg.people)
        opening[self.ids["MERCHANT"]] = lognormal_cents(30_000, 1.0, cfg.merchants)
        opening[self.ids["VASP"]] = 5_000_000 * 100
        opening[self.ids["MULE"]] = lognormal_cents(150, 0.8, cfg.mules)
        opening[self.ids["COLLECTOR"]] = lognormal_cents(300, 0.8, cfg.collectors)
        self.balance = [int(x) for x in opening]
        self.opening = list(self.balance)

    # -- primitives ------------------------------------------------------------

    def _e2e(self, payer: int, ts_us: int) -> str:
        stamp = from_us(ts_us).strftime("%Y%m%d%H%M")
        alphabet = string.ascii_letters + string.digits
        while True:
            suffix = "".join(self.py.choices(alphabet, k=11))
            e2e = f"E{self.accounts[payer].ispb}{stamp}{suffix}"
            if e2e not in self.used_e2e:
                self.used_e2e.add(e2e)
                return e2e

    def pay(self, ts_us: int, payer: int, payee: int, cents: int, case: int | None = None) -> bool:
        if cents < 1 or payer == payee or self.balance[payer] < cents:
            self.skipped += 1
            return False
        self.balance[payer] -= cents
        self.balance[payee] += cents
        e2e = self._e2e(payer, ts_us)
        self.transfers.append(
            Transfer(
                ts_us, e2e, self.accounts[payer].account_id, self.accounts[payee].account_id, cents
            )
        )
        if case is not None:
            self.fraud_case_of[e2e] = case
        return True

    def sample_times(self, n: int) -> np.ndarray:
        """Event times following the Brasilia diurnal profile."""
        cfg = self.cfg
        day = self.np.integers(0, cfg.days, size=n)
        hour = self.np.choice(24, size=n, p=_DIURNAL)
        within = self.np.integers(0, HOUR_US, size=n)
        midnight_brt = cfg.start_us  # start is local midnight
        return midnight_brt + day * 86_400 * US_PER_SECOND + hour * HOUR_US + within


# ----------------------------------------------------------------------------- traffic


def _legit_traffic(w: _World) -> list[tuple[int, int, int, int]]:
    """(ts_us, payer_idx, payee_idx, cents) for ordinary activity, unsorted."""
    cfg, rng = w.cfg, w.np
    people = np.array(w.ids["PERSON"])
    merchants = np.array(w.ids["MERCHANT"])
    vasps = np.array(w.ids["VASP"])
    mules = np.array(w.ids["MULE"] + w.ids["COLLECTOR"])
    events: list[tuple[int, int, int, int]] = []

    def add(ts: np.ndarray, payer: np.ndarray, payee: np.ndarray, cents: np.ndarray) -> None:
        events.extend(zip(ts.tolist(), payer.tolist(), payee.tolist(), cents.tolist(), strict=True))

    def amounts(median_brl: float, sigma: float, n: int) -> np.ndarray:
        cents = np.round(rng.lognormal(np.log(median_brl * 100), sigma, n)).astype(np.int64)
        return np.maximum(cents, 100)

    # Person-to-person, mostly within a small circle of contacts.
    contacts = rng.choice(people, size=(len(people), 8))
    n = rng.poisson(cfg.p2p_per_person_day * cfg.days * len(people))
    payer_pos = rng.integers(0, len(people), size=n)
    payee = contacts[payer_pos, rng.integers(0, 8, size=n)]
    add(w.sample_times(n), people[payer_pos], payee, amounts(60, 1.0, n))

    # Purchases at merchants with Zipf-like popularity.
    popularity = 1.0 / np.arange(1, len(merchants) + 1) ** 0.8
    n = rng.poisson(cfg.purchases_per_person_day * cfg.days * len(people))
    add(
        w.sample_times(n),
        rng.choice(people, size=n),
        rng.choice(merchants, size=n, p=popularity / popularity.sum()),
        amounts(45, 0.9, n),
    )

    # Merchants pay suppliers every day and pay staff on the first day.
    n = rng.poisson(3 * cfg.days * len(merchants))
    add(
        w.sample_times(n),
        rng.choice(merchants, size=n),
        rng.choice(merchants, size=n),
        amounts(800, 0.8, n),
    )
    staff = rng.choice(people, size=(len(merchants), 6))
    pay_ts = cfg.start_us + 10 * HOUR_US + rng.integers(0, 6 * HOUR_US, size=staff.size)
    add(pay_ts, np.repeat(merchants, 6), staff.ravel(), amounts(2_200, 0.3, staff.size))

    # Crypto cash-ins and withdrawals: VASPs are busy hubs.
    n = rng.poisson(cfg.vasp_cash_in_per_person_day * cfg.days * len(people))
    add(
        w.sample_times(n),
        rng.choice(people, size=n),
        rng.choice(vasps, size=n),
        amounts(300, 1.0, n),
    )
    n = n // 2
    add(
        w.sample_times(n),
        rng.choice(vasps, size=n),
        rng.choice(people, size=n),
        amounts(400, 1.0, n),
    )

    # Mules are real people renting out their accounts: they also live their lives.
    n = rng.poisson(0.6 * cfg.days * len(mules))
    add(
        w.sample_times(n),
        rng.choice(people, size=n),
        rng.choice(mules, size=n),
        amounts(80, 0.9, n),
    )
    add(
        w.sample_times(n),
        rng.choice(mules, size=n),
        rng.choice(merchants, size=n),
        amounts(40, 0.9, n),
    )
    return events


# ----------------------------------------------------------------------------- fraud


@dataclass(order=True, slots=True)
class _Step:
    ts_us: int
    seq: int
    kind: str = field(compare=False)  # "root" | "forward"
    case: int = field(compare=False)
    account: int = field(compare=False, default=-1)  # payer of a forward
    payee: int = field(compare=False, default=-1)
    layer: int = field(compare=False, default=0)  # layer of the payee, -1 = final destination
    amount: int = field(compare=False, default=0)


@dataclass(slots=True)
class _Case:
    case_id: int
    depth: int
    root_e2e: str = ""
    victim: int = -1
    amount: int = 0


def _delay_us(w: _World) -> int:
    if w.py.random() < 0.08:  # evasive mule: waits hours
        return int(w.py.uniform(1, 8) * HOUR_US)
    return max(int(w.py.lognormvariate(np.log(2 * MINUTE_US), 0.9)), 5 * US_PER_SECOND)


def _split(w: _World, total: int, parts: int) -> list[int]:
    if parts == 1:
        return [total]
    shares = w.np.dirichlet([2.0] * parts)
    cents = [int(total * s) for s in shares]
    cents[0] += total - sum(cents)
    return [c for c in cents if c > 0]


def _schedule_forwarding(
    w: _World, heap: list[_Step], case: _Case, mule: int, layer: int, received: int, now: int
) -> None:
    py = w.py
    keep = int(received * py.uniform(0.01, 0.05))  # the mule's commission
    budget = received - keep
    if budget <= 0:
        return
    outs: list[tuple[int, int, str]] = []  # (payee, cents, purpose)
    if layer >= case.depth:
        # Cash-out: crypto rails (VASP) or a collector account.
        sink = py.choice(w.ids["VASP"]) if py.random() < 0.6 else py.choice(w.ids["COLLECTOR"])
        outs.extend((sink, c, "cash_out") for c in _split(w, budget, py.choice([1, 1, 2])))
    else:
        if layer >= 2 and py.random() < 0.10:  # triangulation: buy goods at an innocent merchant
            spent = int(budget * py.uniform(0.2, 0.6))
            outs.append((py.choice(w.ids["MERCHANT"]), spent, "purchase"))
            budget -= spent
        if py.random() < 0.05:  # pays an innocent person (rent, marketplace seller)
            spent = int(budget * py.uniform(0.1, 0.3))
            outs.append((py.choice(w.ids["PERSON"]), spent, "third_party"))
            budget -= spent
        fan_out = py.choices([1, 2, 3, 4], weights=[55, 30, 12, 3])[0]
        nxt = py.sample(w.ids["MULE"], k=fan_out)
        for target, cents in zip(nxt, _split(w, budget, fan_out), strict=False):
            if py.random() < 0.08 and cents > 2_000_00:  # structuring into small transfers
                pieces = max(2, cents // int(py.uniform(150, 400) * 100))
                outs.extend((target, c, "mule") for c in _split(w, cents, min(int(pieces), 15)))
            else:
                outs.append((target, cents, "mule"))
    t = now + _delay_us(w)  # the mule (or its script) reacts, then fires a burst
    for payee, cents, purpose in outs:
        t += int(py.uniform(3, 40) * US_PER_SECOND)
        w.seq += 1
        next_layer = layer + 1 if purpose == "mule" else -1
        heapq.heappush(
            heap, _Step(t, w.seq, "forward", case.case_id, mule, payee, next_layer, cents)
        )


def _report_delay_us(w: _World) -> int:
    u = w.py.random()
    if u < 0.25:
        median = 25 * MINUTE_US  # noticed right away (fake bank-employee call, coercion)
    elif u < 0.65:
        median = 4 * HOUR_US
    else:
        median = 30 * HOUR_US  # noticed the next day
    return int(w.py.lognormvariate(np.log(median), 0.6))


def simulate(cfg: SimulationConfig | None = None) -> SimulationResult:
    cfg = cfg or SimulationConfig()
    w = _World(cfg)

    legit = _legit_traffic(w)
    legit.sort()

    heap: list[_Step] = []
    cases: dict[int, _Case] = {}
    roots = w.sample_times(cfg.fraud_cases * 3)
    roots = roots[(roots > cfg.start_us + HOUR_US) & (roots < cfg.end_us - 6 * HOUR_US)]
    depth_choices = [1, 2, 3, 4, 5, 6, 7]
    depth_weights = [10, 20, 25, 20, 12, 8, 5]
    for case_id, ts in enumerate(sorted(roots[: cfg.fraud_cases].tolist())):
        cases[case_id] = _Case(case_id, w.py.choices(depth_choices, weights=depth_weights)[0])
        w.seq += 1
        heapq.heappush(heap, _Step(int(ts), w.seq, "root", case_id))

    li = 0
    while li < len(legit) or heap:
        if heap and (li >= len(legit) or heap[0].ts_us <= legit[li][0]):
            step = heapq.heappop(heap)
            if step.ts_us >= cfg.end_us:
                continue
            _run_step(w, heap, cases, step)
        else:
            ts, payer, payee, cents = legit[li]
            li += 1
            w.pay(ts, payer, payee, cents)

    transfer_of = {t.e2e_id: t for t in w.transfers}
    claims: list[Claim] = []
    case_of_claim: dict[str, int] = {}
    for case in cases.values():
        if not case.root_e2e:
            continue
        root = transfer_of[case.root_e2e]
        reported = root.ts_us + _report_delay_us(w)
        if reported >= cfg.end_us:
            continue  # not reported inside the simulated window
        claim_id = f"MED-{from_us(reported):%Y%m%d}-{case.case_id:05d}"
        claims.append(Claim(claim_id, root.e2e_id, reported, root.amount_cents))
        case_of_claim[claim_id] = case.case_id
    claims.sort(key=lambda c: (c.reported_us, c.claim_id))

    stats = {
        "transfers": len(w.transfers),
        "fraud_transfers": len(w.fraud_case_of),
        "claims": len(claims),
        "skipped_infeasible": w.skipped,
    }
    return SimulationResult(
        config=cfg,
        accounts=w.accounts,
        opening_balances={a.account_id: b for a, b in zip(w.accounts, w.opening, strict=True)},
        transfers=w.transfers,
        claims=claims,
        fraud_case_of=w.fraud_case_of,
        case_of_claim=case_of_claim,
        stats=stats,
    )


def _run_step(w: _World, heap: list[_Step], cases: dict[int, _Case], step: _Step) -> None:
    case = cases[step.case]
    if step.kind == "root":
        mule = w.py.choice(w.ids["MULE"])
        for _ in range(30):  # find a victim who can actually be robbed
            victim = w.py.choice(w.ids["PERSON"])
            if w.balance[victim] >= 1_000_00:
                break
        else:
            return
        amount = min(int(w.balance[victim] * w.py.uniform(0.5, 0.95)), 30_000_00)
        if w.pay(step.ts_us, victim, mule, amount, case.case_id):
            case.root_e2e = w.transfers[-1].e2e_id
            case.victim, case.amount = victim, amount
            _schedule_forwarding(w, heap, case, mule, 1, amount, step.ts_us)
        return

    cents = min(step.amount, w.balance[step.account])  # forward what is really there
    if cents >= 100 and w.pay(step.ts_us, step.account, step.payee, cents, case.case_id):
        if step.layer > 0:
            _schedule_forwarding(w, heap, case, step.payee, step.layer, cents, step.ts_us)
        elif w.accounts[step.payee].role == "COLLECTOR":
            # Collectors sit on the money for a while, then convert it to crypto.
            w.seq += 1
            later = step.ts_us + int(w.py.uniform(1, 24) * HOUR_US)
            share = int(cents * w.py.uniform(0.8, 1.0))
            vasp = w.py.choice(w.ids["VASP"])
            heapq.heappush(
                heap, _Step(later, w.seq, "forward", case.case_id, step.payee, vasp, -1, share)
            )


# ----------------------------------------------------------------------------- landing zone


def _tx_payload(t: Transfer, ispb_of: dict[str, str]) -> dict[str, object]:
    return {
        "schema_version": 1,
        "end_to_end_id": t.e2e_id,
        "settled_at": format_timestamp(t.ts_us),
        "amount": decimal_string_from_cents(t.amount_cents),
        "currency": "BRL",
        "payer": {"account_id": t.payer, "ispb": ispb_of[t.payer]},
        "payee": {"account_id": t.payee, "ispb": ispb_of[t.payee]},
    }


def landing_records(result: SimulationResult) -> Iterator[tuple[int, str, str]]:
    """``(publish_ts_us, topic, json)`` in publish order - what a Kafka topic would hold,
    including at-least-once duplicates and a few malformed records."""
    rng = random.Random(result.config.seed + 1)
    ispb_of = result.ispb_of
    out: list[tuple[int, str, str]] = []
    for t in result.transfers:
        payload = _tx_payload(t, ispb_of)
        out.append((t.ts_us, "pix.transactions.v1", json.dumps(payload, separators=(",", ":"))))
        if rng.random() < result.config.duplicate_rate:  # producer retry after a timeout
            late = t.ts_us + rng.randint(1, 120) * US_PER_SECOND
            out.append((late, "pix.transactions.v1", json.dumps(payload, separators=(",", ":"))))
        if rng.random() < result.config.malformed_rate:
            bad = dict(payload)
            corruption = rng.choice(["e2e", "amount", "self"])
            if corruption == "e2e":
                bad["end_to_end_id"] = str(bad["end_to_end_id"])[:-3]
            elif corruption == "amount":
                bad["amount"] = "-" + str(bad["amount"])
            else:
                bad["payee"] = bad["payer"]
            out.append((t.ts_us, "pix.transactions.v1", json.dumps(bad, separators=(",", ":"))))
    roots = {t.e2e_id: t for t in result.transfers if t.e2e_id in result.fraud_case_of}
    for c in result.claims:
        payload = {
            "schema_version": 1,
            "claim_id": c.claim_id,
            "root_end_to_end_id": c.root_e2e_id,
            "victim_account_id": roots[c.root_e2e_id].payer,
            "reported_at": format_timestamp(c.reported_us),
            "claimed_amount": decimal_string_from_cents(c.claimed_amount_cents),
            "fraud_type": rng.choice(["SCAM", "SCAM", "SCAM", "ACCOUNT_TAKEOVER", "COERCION"]),
        }
        out.append((c.reported_us, "med.claims.v1", json.dumps(payload, separators=(",", ":"))))
    out.sort(key=lambda r: r[0])
    yield from out


def write_landing(result: SimulationResult, root: Path) -> dict[str, object]:
    """Write the landing zone: one JSON-lines file per topic and hour (Brasilia time),
    reference snapshots, and the ground truth in a separate folder."""
    root.mkdir(parents=True, exist_ok=True)
    handles: dict[Path, list[str]] = {}
    for publish_ts, topic, line in landing_records(result):
        local = from_us(publish_ts + BRT_OFFSET_US)
        path = root / topic / f"{local:%Y-%m-%dT%H}.jsonl"
        handles.setdefault(path, []).append(line)
    for path, lines in handles.items():
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_text("\n".join(lines) + "\n", encoding="utf-8")

    ref = root / "reference"
    ref.mkdir(exist_ok=True)
    with (ref / "accounts.jsonl").open("w", encoding="utf-8") as fh:
        for a in result.accounts:
            row = {k: v for k, v in asdict(a).items() if k not in ("role", "opened_at_us")}
            row["opened_at"] = format_timestamp(a.opened_at_us)
            fh.write(json.dumps(row) + "\n")
    with (ref / "psps.jsonl").open("w", encoding="utf-8") as fh:
        for ispb, name, _ in PSPS:
            fh.write(json.dumps({"ispb": ispb, "name": name}) + "\n")
    with (ref / "opening_balances.jsonl").open("w", encoding="utf-8") as fh:
        as_of = format_timestamp(result.config.start_us)
        for account, cents in result.opening_balances.items():
            fh.write(
                json.dumps(
                    {
                        "account_id": account,
                        "as_of": as_of,
                        "balance": decimal_string_from_cents(cents),
                    }
                )
                + "\n"
            )

    truth = root.parent / "ground_truth"
    truth.mkdir(parents=True, exist_ok=True)
    with (truth / "account_roles.jsonl").open("w", encoding="utf-8") as fh:
        for a in result.accounts:
            fh.write(json.dumps({"account_id": a.account_id, "role": a.role}) + "\n")
    with (truth / "fraud_transfers.jsonl").open("w", encoding="utf-8") as fh:
        for e2e, case in result.fraud_case_of.items():
            fh.write(json.dumps({"end_to_end_id": e2e, "case_id": case}) + "\n")
    with (truth / "claims.jsonl").open("w", encoding="utf-8") as fh:
        for claim_id, case in result.case_of_claim.items():
            fh.write(json.dumps({"claim_id": claim_id, "case_id": case}) + "\n")

    manifest: dict[str, object] = {
        "config": {
            k: (v.isoformat() if isinstance(v, datetime) else v)
            for k, v in asdict(result.config).items()
        },
        "stats": result.stats,
        "first_business_date": f"{from_us(result.config.start_us + BRT_OFFSET_US):%Y-%m-%d}",
    }
    (root / "manifest.json").write_text(json.dumps(manifest, indent=2), encoding="utf-8")
    return manifest
