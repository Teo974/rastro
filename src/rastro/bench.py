"""Latency of the online tracer: one claim, all five rules, as world size grows."""

from __future__ import annotations

import json
import platform
import statistics
import time
from pathlib import Path

from rastro.domain import TrackingParams
from rastro.ledger import Ledger
from rastro.simulator import SimulationConfig, simulate
from rastro.tracing import trace_claim


def _ms(seconds: float) -> str:
    return f"{seconds * 1_000:.2f} ms"


def run_benchmark(people: list[int], *, days: int, sample: int, out: Path) -> list[tuple[str, ...]]:
    rows: list[tuple[str, ...]] = []
    raw: list[dict[str, object]] = []
    params = TrackingParams()
    for n in people:
        cfg = SimulationConfig.scaled(n, days=days)
        world = simulate(cfg)
        t0 = time.perf_counter()
        ledger = Ledger(world.transfers, world.opening_balances)
        build = time.perf_counter() - t0
        timings, edges = [], []
        for claim in world.claims[:sample]:
            t1 = time.perf_counter()
            result = trace_claim(ledger, claim, params, terminal=world.terminal_accounts)
            timings.append(time.perf_counter() - t1)
            edges.append(len(result.graph.edges))
        q = statistics.quantiles(timings, n=20) if len(timings) > 1 else timings * 19
        rows.append(
            (
                f"{n:,}",
                f"{len(world.transfers):,}",
                f"{build:.1f} s",
                str(len(timings)),
                _ms(statistics.median(timings)),
                _ms(q[-1]),
                _ms(max(timings)),
                str(max(edges)),
            )
        )
        raw.append(
            {
                "people": n,
                "transfers": len(world.transfers),
                "ledger_build_s": round(build, 2),
                "claims": len(timings),
                "p50_ms": round(statistics.median(timings) * 1e3, 3),
                "p95_ms": round(q[-1] * 1e3, 3),
                "max_ms": round(max(timings) * 1e3, 3),
                "max_edges": max(edges),
            }
        )
    out.mkdir(parents=True, exist_ok=True)
    (out / "bench.json").write_text(
        json.dumps(
            {
                "machine": f"{platform.system()} {platform.machine()}, "
                f"Python {platform.python_version()}",
                "results": raw,
            },
            indent=2,
        ),
        encoding="utf-8",
    )
    return rows
