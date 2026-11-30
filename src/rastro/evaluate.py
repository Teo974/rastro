"""Offline evaluation of blocking strategies against the simulator's ground truth.

For each claim, in the order claims are reported, a strategy decides where to
block and how much. Blocks are applied against the account's *real* balance at
decision time, and a centavo blocked for one claim cannot be blocked again for
another (mule accounts are reused across scams). Outcomes:

* **recovered**  - blocked on fraud-controlled accounts (mules, collectors);
* **collateral** - blocked on innocent accounts (merchants, people paid by mules);
* **escalated**  - value that already reached a cash-out rail (VASP);
* **notifications** - infraction notifications sent (operational cost).

The data-freshness experiment models a pipeline that lags by ``latency``: the
ledger visible when the claim is processed ends ``latency`` before the decision,
and a claim about money the pipeline has not seen yet waits until it shows up.
"""

from __future__ import annotations

import json
import statistics
from collections import defaultdict
from collections.abc import Iterable, Mapping
from dataclasses import asdict, dataclass, field
from pathlib import Path

from rastro.domain import (
    US_PER_SECOND,
    Action,
    AllocationRule,
    Claim,
    TrackingParams,
    format_brl,
    format_duration_us,
)
from rastro.ledger import Ledger
from rastro.tracing import trace_claim

FRAUD_ROLES = frozenset({"MULE", "COLLECTOR"})
MINUTE_US = 60 * US_PER_SECOND


@dataclass(frozen=True, slots=True)
class Outcome:
    strategy: str
    claims: int
    claimed_cents: int
    recovered_cents: int
    collateral_cents: int
    escalated_cents: int
    notifications: int
    p95_notifications: float
    innocent_accounts: int

    @property
    def recovery_rate(self) -> float:
        return self.recovered_cents / self.claimed_cents if self.claimed_cents else 0.0

    @property
    def collateral_rate(self) -> float:
        return self.collateral_cents / self.claimed_cents if self.claimed_cents else 0.0

    @property
    def avg_notifications(self) -> float:
        return self.notifications / self.claims if self.claims else 0.0

    def as_dict(self) -> dict[str, object]:
        data: dict[str, object] = asdict(self)
        data.update(
            recovery_rate=round(self.recovery_rate, 4),
            collateral_rate=round(self.collateral_rate, 4),
            avg_notifications=round(self.avg_notifications, 2),
        )
        return data


@dataclass(slots=True)
class Evaluator:
    ledger: Ledger
    claims: list[Claim]
    roles: Mapping[str, str]
    terminal: frozenset[str] = field(default_factory=frozenset)

    def run(
        self,
        strategy: str,
        rule: AllocationRule | None,
        params: TrackingParams,
        *,
        latency_us: int = 0,
        claims: Iterable[Claim] | None = None,
    ) -> Outcome:
        """``rule=None`` is the MED 1.0 baseline: block at the first receiving account only."""
        blocked: defaultdict[str, int] = defaultdict(int)
        innocent: set[str] = set()
        selected = sorted(
            claims if claims is not None else self.claims, key=lambda c: (c.reported_us, c.claim_id)
        )
        claimed = recovered = collateral = escalated = 0
        per_claim_notifications: list[int] = []
        for claim in selected:
            root = self.ledger.get(claim.root_e2e_id)
            decision = max(claim.reported_us, root.ts_us + latency_us)
            if rule is None:
                plan = [(root.payee, claim.claimed_amount_cents, Action.BLOCK)]
            else:
                result = trace_claim(
                    self.ledger,
                    claim,
                    params,
                    rules=[rule],
                    terminal=self.terminal,
                    as_of_us=decision - latency_us,
                )
                plan = [(r.account, r.amount_cents, r.action) for r in result.recommendations(rule)]
            got = sent = 0
            for account, amount, action in plan:
                if action is Action.ESCALATE:
                    escalated += amount
                    sent += 1
                    continue
                available = self.ledger.balance_at(account, decision) - blocked[account]
                take = min(amount, available)
                if take <= 0:
                    continue
                sent += 1
                blocked[account] += take
                if self.roles.get(account) in FRAUD_ROLES:
                    got += take
                else:
                    collateral += take
                    innocent.add(account)
            claimed += claim.claimed_amount_cents
            recovered += min(got, claim.claimed_amount_cents)
            per_claim_notifications.append(sent)
        p95 = (
            statistics.quantiles(per_claim_notifications, n=20)[-1]
            if len(per_claim_notifications) > 1
            else float(sum(per_claim_notifications))
        )
        return Outcome(
            strategy=strategy,
            claims=len(selected),
            claimed_cents=claimed,
            recovered_cents=recovered,
            collateral_cents=collateral,
            escalated_cents=escalated,
            notifications=sum(per_claim_notifications),
            p95_notifications=round(p95, 1),
            innocent_accounts=len(innocent),
        )


@dataclass(slots=True)
class EvaluationReport:
    strategies: list[Outcome]
    freshness: list[tuple[str, int, Outcome]]  # (label, latency_us, outcome)
    hop_window: list[tuple[str, Outcome]]
    max_hops: list[tuple[int, Outcome]]
    reporting_delay: list[tuple[str, Outcome, Outcome]]  # (bucket, MED 1.0, MED 2.0)
    params: TrackingParams
    default_rule: AllocationRule

    def to_json(self) -> dict[str, object]:
        return {
            "params": asdict(self.params),
            "default_rule": self.default_rule.value,
            "strategies": [o.as_dict() for o in self.strategies],
            "freshness": [
                {"latency": label, "latency_us": us, **o.as_dict()}
                for label, us, o in self.freshness
            ],
            "hop_window": [{"hop_window": label, **o.as_dict()} for label, o in self.hop_window],
            "max_hops": [{"max_hops": hops, **o.as_dict()} for hops, o in self.max_hops],
            "reporting_delay": [
                {"bucket": b, "med1": m1.as_dict(), "med2": m2.as_dict()}
                for b, m1, m2 in self.reporting_delay
            ],
        }


FRESHNESS = (
    ("streaming (seconds)", 5 * US_PER_SECOND),
    ("micro-batch (5 min)", 5 * MINUTE_US),
    ("hourly batch", 60 * MINUTE_US),
    ("6-hourly batch", 6 * 60 * MINUTE_US),
    ("daily batch", 24 * 60 * MINUTE_US),
)
HOP_WINDOWS = (("5 min", 300), ("15 min", 900), ("30 min", 1_800), ("2 h", 7_200), ("6 h", 21_600))
MAX_HOPS = (1, 2, 3, 5, 8)
DELAY_BUCKETS = (
    ("up to 30 min", 0, 30 * MINUTE_US),
    ("30 min to 4 h", 30 * MINUTE_US, 240 * MINUTE_US),
    ("4 h to 24 h", 240 * MINUTE_US, 1_440 * MINUTE_US),
    ("over 24 h", 1_440 * MINUTE_US, 10**18),
)


def evaluate(
    evaluator: Evaluator,
    params: TrackingParams | None = None,
    default_rule: AllocationRule = AllocationRule.LIBR,
) -> EvaluationReport:
    params = params or TrackingParams()
    strategies = [evaluator.run("MED 1.0 (first account only)", None, params)]
    strategies += [
        evaluator.run(f"MED 2.0 + {rule.value}", rule, params) for rule in AllocationRule
    ]

    freshness = [
        (label, us, evaluator.run(label, default_rule, params, latency_us=us))
        for label, us in FRESHNESS
    ]
    hop_window = [
        (
            label,
            evaluator.run(
                label,
                default_rule,
                TrackingParams(
                    params.max_hops,
                    seconds,
                    params.min_transaction_amount_cents,
                    params.max_transactions,
                ),
            ),
        )
        for label, seconds in HOP_WINDOWS
    ]
    max_hops = [
        (
            hops,
            evaluator.run(
                f"max_hops={hops}",
                default_rule,
                TrackingParams(
                    hops,
                    params.hop_window_s,
                    params.min_transaction_amount_cents,
                    params.max_transactions,
                ),
            ),
        )
        for hops in MAX_HOPS
    ]
    delay = []
    for label, lo, hi in DELAY_BUCKETS:
        bucket = [
            c
            for c in evaluator.claims
            if lo <= c.reported_us - evaluator.ledger.get(c.root_e2e_id).ts_us < hi
        ]
        if bucket:
            delay.append(
                (
                    label,
                    evaluator.run(label, None, params, claims=bucket),
                    evaluator.run(label, default_rule, params, claims=bucket),
                )
            )
    return EvaluationReport(
        strategies, freshness, hop_window, max_hops, delay, params, default_rule
    )


# ----------------------------------------------------------------------------- rendering


def _pct(x: float) -> str:
    return f"{100 * x:.1f}%"


def render_markdown(report: EvaluationReport, dataset: Mapping[str, object]) -> str:
    p = report.params
    lines = [
        "# Evaluation — blocking strategies vs. ground truth",
        "",
        f"Dataset: {dataset.get('claims')} MED claims, {dataset.get('transfers'):,} Pix transfers "
        f"({dataset.get('days')} simulated days, seed {dataset.get('seed')}).  ",
        f"Tracking parameters: MaxHops={p.max_hops}, HopWindow={p.hop_window_s // 60} min, "
        f"MinTransactionAmount={format_brl(p.min_transaction_amount_cents)}, "
        f"MaxTransactions={p.max_transactions}. "
        f"Default rule for the sweeps: `{report.default_rule.value}`.",
        "",
        "## Strategies",
        "",
        "| Strategy | Recovered | Innocent money frozen | Reached cash-out "
        "| Notifications / claim (p95) | Innocent accounts hit |",
        "|---|---:|---:|---:|---:|---:|",
    ]
    lines.extend(
        f"| {o.strategy} | **{_pct(o.recovery_rate)}** | {_pct(o.collateral_rate)} | "
        f"{_pct(o.escalated_cents / o.claimed_cents)} | "
        f"{o.avg_notifications:.1f} ({o.p95_notifications:g}) | {o.innocent_accounts} |"
        for o in report.strategies
    )
    lines += [
        "",
        "Percentages are relative to the total claimed amount. Recovered money is capped at "
        "each claim's amount; a centavo blocked for one claim is not available to another.",
        "",
        "## Data freshness: what pipeline latency costs",
        "",
        "| Pipeline | Latency | Recovered | vs. streaming |",
        "|---|---:|---:|---:|",
    ]
    base = report.freshness[0][2].recovery_rate if report.freshness else 0.0
    for label, us, o in report.freshness:
        lost = (o.recovery_rate - base) / base if base else 0.0
        lines.append(
            f"| {label} | {format_duration_us(us)} | **{_pct(o.recovery_rate)}** | "
            f"{lost * 100:+.0f}% |"
        )
    lines += [
        "",
        "## Hop window",
        "",
        "| HopWindow | Recovered | Innocent money frozen | Notifications / claim |",
        "|---|---:|---:|---:|",
    ]
    lines += [
        f"| {label} | {_pct(o.recovery_rate)} | {_pct(o.collateral_rate)} "
        f"| {o.avg_notifications:.1f} |"
        for label, o in report.hop_window
    ]
    lines += [
        "",
        "## Depth (MaxHops)",
        "",
        "| MaxHops | Recovered | Innocent money frozen | Notifications / claim |",
        "|---|---:|---:|---:|",
    ]
    lines += [
        f"| {hops} | {_pct(o.recovery_rate)} | {_pct(o.collateral_rate)} "
        f"| {o.avg_notifications:.1f} |"
        for hops, o in report.max_hops
    ]
    lines += [
        "",
        "## Victim reporting delay",
        "",
        "| Reported within | Claims | MED 1.0 recovered | MED 2.0 recovered |",
        "|---|---:|---:|---:|",
    ]
    lines += [
        f"| {b} | {m2.claims} | {_pct(m1.recovery_rate)} | {_pct(m2.recovery_rate)} |"
        for b, m1, m2 in report.reporting_delay
    ]
    lines += [
        "",
        "Caveats: synthetic data; blocks do not feed back into the simulated future; "
        "results depend on the mule behaviour assumed in `rastro/simulator.py`.",
        "",
    ]
    return "\n".join(lines)


def write_report(report: EvaluationReport, dataset: Mapping[str, object], out_dir: Path) -> Path:
    out_dir.mkdir(parents=True, exist_ok=True)
    (out_dir / "evaluation.json").write_text(
        json.dumps({"dataset": dict(dataset), **report.to_json()}, indent=2), encoding="utf-8"
    )
    path = out_dir / "evaluation.md"
    path.write_text(render_markdown(report, dataset), encoding="utf-8")
    return path
