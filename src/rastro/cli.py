"""``rastro`` command line: one entry point for every job (local, Airflow, CI)."""

from __future__ import annotations

import argparse
import json
import shutil
import sys
import time
from collections.abc import Callable, Sequence
from contextlib import contextmanager
from pathlib import Path
from typing import Any

from rich.console import Console
from rich.panel import Panel
from rich.table import Table

from rastro.config import Settings
from rastro.domain import (
    AllocationRule,
    TrackingParams,
    format_brl,
    format_timestamp,
    parse_duration,
    parse_timestamp,
)

console = Console()


# ----------------------------------------------------------------------------- helpers


@contextmanager
def step(title: str):  # type: ignore[no-untyped-def]
    console.print(f"[bold cyan]▸ {title}[/]")
    start = time.perf_counter()
    yield
    console.print(f"  [dim]done in {time.perf_counter() - start:.1f}s[/]")


def settings_from(args: argparse.Namespace) -> Settings:
    return Settings.from_env(
        data_dir=Path(args.data_dir) if getattr(args, "data_dir", None) else None,
        lake_format=getattr(args, "lake_format", None),
    )


def claim_lake(settings: Settings, mode: str, *, reset: bool) -> None:
    """A Parquet table is either batch-managed or stream-managed (``_spark_metadata``),
    never both: refuse to mix them unless asked to rebuild. Delta handles both."""
    marker = settings.lake_dir / "_written_by"
    if reset:
        shutil.rmtree(settings.lake_dir, ignore_errors=True)
        shutil.rmtree(settings.checkpoint_dir, ignore_errors=True)
    if settings.lake_format == "parquet" and marker.exists() and marker.read_text().strip() != mode:
        console.print(
            f"[red]{settings.lake_dir} was built by the {marker.read_text().strip()} pipeline.[/] "
            f"Re-run with --reset to rebuild it with the {mode} pipeline."
        )
        raise SystemExit(2)
    settings.lake_dir.mkdir(parents=True, exist_ok=True)
    marker.write_text(mode)


def params_from(args: argparse.Namespace) -> TrackingParams:
    return TrackingParams(
        max_hops=args.max_hops,
        hop_window_s=parse_duration(args.hop_window),
        min_transaction_amount_cents=round(args.min_amount * 100),
        max_transactions=args.max_transactions,
    )


def rules_from(values: Sequence[str] | None) -> tuple[AllocationRule, ...]:
    return tuple(AllocationRule(v) for v in values) if values else tuple(AllocationRule)


def add_params(p: argparse.ArgumentParser) -> None:
    g = p.add_argument_group("MED 2.0 tracking parameters")
    g.add_argument("--max-hops", type=int, default=5, help="MaxHops (root = hop 1)")
    g.add_argument("--hop-window", default="30m", help="HopWindow, e.g. 15m, 2h")
    g.add_argument("--min-amount", type=float, default=10.0, help="MinTransactionAmount in reais")
    g.add_argument("--max-transactions", type=int, default=1_000, help="MaxTransactions per graph")


def spark_session(settings: Settings, app: str, *, kafka: bool = False):  # type: ignore[no-untyped-def]
    try:
        from rastro.spark.session import get_spark
    except ImportError:  # pragma: no cover - friendly message for a missing extra
        console.print(
            "[red]PySpark is not installed: pip install -e '.[spark]' (Java 17+ needed)[/]"
        )
        raise SystemExit(2) from None
    return get_spark(settings, app, kafka=kafka)


def table(title: str, columns: Sequence[str], rows: Sequence[Sequence[Any]], **kw: Any) -> Table:
    t = Table(title=title, title_justify="left", header_style="bold", **kw)
    for i, c in enumerate(columns):
        t.add_column(c, justify="left" if i == 0 else "right")
    for r in rows:
        t.add_row(*[str(v) for v in r])
    return t


# ----------------------------------------------------------------------------- commands


def cmd_simulate(args: argparse.Namespace) -> None:
    from rastro.simulator import SimulationConfig, simulate, write_landing

    settings = settings_from(args)
    if args.fresh and settings.data_dir.exists():
        shutil.rmtree(settings.data_dir)
    cfg = SimulationConfig.scaled(
        args.people, days=args.days, fraud_cases=args.cases, seed=args.seed
    )
    with step(f"Simulating {cfg.days} days, {cfg.people:,} people, {cfg.fraud_cases} scams"):
        result = simulate(cfg)
        if not args.skip_landing:
            manifest = write_landing(result, settings.landing_dir)
            console.print(f"  landing zone: {settings.landing_dir}  {manifest['stats']}")
    if args.kafka:
        from rastro.kafka_io import publish

        speed = f"{args.speedup:g}x real time" if args.speedup else "as fast as possible"
        with step(f"Publishing to Kafka at {settings.kafka_bootstrap} ({speed})"):
            sent = publish(result, settings.kafka_bootstrap, speedup=args.speedup)
        console.print(f"  {dict(sent)}")


def cmd_lake(args: argparse.Namespace) -> None:
    from rastro.spark.lake import build_lake

    settings = settings_from(args)
    claim_lake(settings, "batch", reset=getattr(args, "reset", False))
    with step(f"Building the lake ({settings.lake_format}) at {settings.lake_dir}"):
        report = build_lake(spark_session(settings, "rastro-lake"), settings)
    console.print(f"  bronze {report.bronze}\n  silver {report.silver}")
    console.print(
        f"  gold   balance rows={report.balance_rows:,}  mule alerts={report.mule_alerts:,}"
    )


def cmd_trace_batch(args: argparse.Namespace) -> None:
    from rastro.spark.jobs import run_trace_batch

    settings = settings_from(args)
    params = params_from(args)
    with step("Tracing every claim with Spark (frontier expansion + cogrouped replay)"):
        counts = run_trace_batch(
            spark_session(settings, "rastro-trace"),
            settings,
            params,
            rules_from(args.rules),
            claims_filter=args.where,
        )
    console.print(f"  {counts}")
    if args.publish_postgres:
        cmd_publish_serving(args)


def _load_online(settings: Settings):  # type: ignore[no-untyped-def]
    from rastro.lakeio import load_claims, load_ledger, load_terminal_accounts, read_pandas

    ledger = load_ledger(settings)
    claims = {c.claim_id: c for c in load_claims(settings)}
    accounts = read_pandas(settings, "silver", "accounts").set_index("account_id")
    return ledger, claims, load_terminal_accounts(settings), accounts


def cmd_trace(args: argparse.Namespace) -> None:
    from rastro.tracing import trace_claim

    settings = settings_from(args)
    ledger, claims, terminal, accounts = _load_online(settings)
    if args.claim_id not in claims:
        console.print(f"[red]unknown claim {args.claim_id}; try `rastro claims`[/]")
        raise SystemExit(1)
    claim = claims[args.claim_id]
    rule = AllocationRule(args.rule)
    as_of = parse_timestamp(args.as_of) if args.as_of else None
    start = time.perf_counter()
    result = trace_claim(ledger, claim, params_from(args), terminal=terminal, as_of_us=as_of)
    elapsed_ms = (time.perf_counter() - start) * 1_000

    if args.format == "json":
        print(json.dumps(_trace_json(result, rule), indent=2))
        return
    if args.format == "mermaid":
        print(_trace_mermaid(result, rule, accounts["segment"].to_dict()))
        return

    g = result.graph
    root = g.root
    console.print(
        Panel.fit(
            f"[bold]{claim.claim_id}[/]  root {root.e2e_id}\n"
            f"victim {root.payer} → {root.payee}  {format_brl(root.amount_cents)} "
            f"at {format_timestamp(root.ts_us)}\n"
            f"traced as of {format_timestamp(g.as_of_us)}  ·  {len(g.edges)} transfers, "
            f"{len(g.account_hops)} accounts, depth {g.depth}"
            f"{'  [yellow](truncated)[/]' if g.truncated else ''}"
            f"  ·  {elapsed_ms:.1f} ms for {len(result.allocations)} rules",
            title="MED 2.0 trace",
        )
    )
    recs = result.recommendations(rule)
    rows = [
        (
            r.rank,
            r.account,
            accounts.loc[r.account, "ispb"] if r.account in accounts.index else "?",
            accounts.loc[r.account, "segment"] if r.account in accounts.index else "?",
            r.hop,
            r.action.value,
            format_brl(r.amount_cents),
            "" if r.balance_cents is None else format_brl(r.balance_cents),
        )
        for r in recs[: args.top]
    ]
    console.print(
        table(
            f"Infraction notifications · rule {rule.value} "
            f"(top {min(args.top, len(recs))} of {len(recs)})",
            ["#", "account", "PSP (ISPB)", "segment", "hop", "action", "amount", "balance"],
            rows,
        )
    )
    comparison = []
    for r, a in result.allocations.items():
        comparison.append(
            (
                r.value,
                format_brl(a.total_traced_cents),
                format_brl(a.total_absorbed_cents),
                format_brl(a.exited_cents),
                len(result.recommendations(r)),
            )
        )
    console.print(
        table(
            "Where the money is, by rule",
            ["rule", "still held", "reached cash-out", "left the graph", "notifications"],
            comparison,
        )
    )


def _trace_json(result, rule: AllocationRule) -> dict[str, Any]:  # type: ignore[no-untyped-def]
    g = result.graph
    return {
        "claim_id": result.claim_id,
        "root": g.root._asdict(),
        "as_of": format_timestamp(g.as_of_us),
        "truncated": g.truncated,
        "edges": [{"hop": e.hop, **e.transfer._asdict()} for e in g.edges],
        "recommendations": [
            {
                "rank": r.rank,
                "account": r.account,
                "hop": r.hop,
                "action": r.action.value,
                "amount_cents": r.amount_cents,
                "balance_cents": r.balance_cents,
            }
            for r in result.recommendations(rule)
        ],
    }


def _trace_mermaid(  # type: ignore[no-untyped-def]
    result, rule: AllocationRule, segments: dict[str, str], limit: int = 40
) -> str:
    """Flowchart of the trace: VASPs as hexagons, merchants as rounded boxes."""
    g = result.graph
    held = {r.account: r for r in result.recommendations(rule)}
    nodes = {g.victim: "victim"}
    lines = ["flowchart LR"]
    for edge in g.edges[:limit]:
        t = edge.transfer
        for account in (t.payer, t.payee):
            if account not in nodes:
                nodes[account] = account
        lines.append(f'  {t.payer} -- "{format_brl(t.amount_cents)}" --> {t.payee}')
    decl = []
    for account in nodes:
        segment = segments.get(account, "RETAIL")
        label = account if segment == "RETAIL" else f"{account} · {segment.lower()}"
        if account in held:
            r = held[account]
            verb = "block" if r.action.value == "BLOCK" else "escalate"
            label += f"<br/><b>{verb} {format_brl(r.amount_cents)}</b>"
        if account == g.victim:
            shape = f'(["victim<br/>{account}"])'
        elif segment == "VASP":
            shape = f'{{{{"{label}"}}}}'
        elif segment == "MERCHANT":
            shape = f'("{label}")'
        else:
            shape = f'["{label}"]'
        decl.append(f"  {account}{shape}{':::hit' if account in held else ''}")
    lines[1:1] = decl
    lines.append("  classDef hit stroke-width:3px")
    if len(g.edges) > limit:
        lines.append(f"  %% {len(g.edges) - limit} more transfers not drawn")
    return "\n".join(lines)


def cmd_claims(args: argparse.Namespace) -> None:
    from rastro.tracing import trace_claim

    settings = settings_from(args)
    ledger, claims, terminal, _ = _load_online(settings)
    rows = []
    for c in list(claims.values())[: args.limit]:
        res = trace_claim(
            ledger, c, TrackingParams(), rules=[AllocationRule.LIBR], terminal=terminal
        )
        delay_min = (c.reported_us - ledger.get(c.root_e2e_id).ts_us) / 60e6
        rows.append(
            (
                c.claim_id,
                format_brl(c.claimed_amount_cents),
                f"{delay_min:,.0f} min",
                len(res.graph.edges),
                res.graph.depth,
                format_brl(res.allocations[AllocationRule.LIBR].total_traced_cents),
            )
        )
    console.print(
        table(
            "MED claims",
            ["claim", "claimed", "reported after", "transfers", "depth", "traceable (libr)"],
            rows,
        )
    )


def cmd_quality(args: argparse.Namespace) -> None:
    from rastro.warehouse import run_quality_checks

    settings = settings_from(args)
    with step("Running data-quality gates (DuckDB over the lake)"):
        results = run_quality_checks(settings)
    rows = [
        (
            "✅" if r.passed else ("❌" if r.severity == "error" else "⚠️"),
            r.name,
            r.severity,
            r.failing,
            r.description,
        )
        for r in results
    ]
    t = Table(title="Data quality", title_justify="left", header_style="bold")
    for c in ("", "check", "severity", "failing rows", "rule"):
        t.add_column(c)
    for r in rows:
        t.add_row(*[str(v) for v in r])
    console.print(t)
    if any(not r.passed and r.severity == "error" for r in results):
        raise SystemExit(1)


def cmd_marts(args: argparse.Namespace) -> None:
    from rastro.warehouse import build_marts, query

    settings = settings_from(args)
    with step(f"Building DuckDB marts in {settings.warehouse_path}"):
        counts = build_marts(settings)
    console.print(table("Marts", ["table", "rows"], sorted(counts.items())))
    rows = query(
        settings,
        "SELECT rule, claims, blockable_share, escalated_share, avg_notifications "
        "FROM marts.med_rule_comparison",
    )
    console.print(
        table(
            "marts.med_rule_comparison",
            ["rule", "claims", "blockable", "reached cash-out", "notifications/claim"],
            [(r, c, f"{b:.1%}", f"{e:.1%}", n) for r, c, b, e, n in rows],
        )
    )


def cmd_evaluate(args: argparse.Namespace) -> None:
    from rastro.charts import write_charts
    from rastro.evaluate import Evaluator, evaluate, write_report

    settings = settings_from(args)
    ledger, claims, terminal, _ = _load_online(settings)
    roles = {}
    with (settings.ground_truth_dir / "account_roles.jsonl").open(encoding="utf-8") as fh:
        for line in fh:
            row = json.loads(line)
            roles[row["account_id"]] = row["role"]
    manifest = json.loads((settings.landing_dir / "manifest.json").read_text(encoding="utf-8"))
    dataset = {
        "claims": len(claims),
        "transfers": len(ledger),
        "days": manifest["config"]["days"],
        "seed": manifest["config"]["seed"],
    }
    with step("Evaluating blocking strategies against the ground truth"):
        report = evaluate(
            Evaluator(ledger, list(claims.values()), roles, terminal), params_from(args)
        )
        path = write_report(report, dataset, Path(args.out))
        charts = write_charts(report, Path(args.charts) if args.charts else Path(args.out))
    console.print(f"  report: {path}\n  charts: {', '.join(str(c) for c in charts)}")
    rows = [
        (
            o.strategy,
            f"{o.recovery_rate:.1%}",
            f"{o.collateral_rate:.1%}",
            f"{o.avg_notifications:.1f}",
        )
        for o in report.strategies
    ]
    console.print(
        table(
            "Blocking strategies",
            ["strategy", "recovered", "innocent frozen", "notifications/claim"],
            rows,
        )
    )


def cmd_stream(args: argparse.Namespace) -> None:
    from rastro.spark.streaming import StreamOptions, run

    settings = settings_from(args)
    opts = StreamOptions(
        source=args.source,
        once=args.once,
        trigger_seconds=args.trigger_seconds,
        files_per_trigger=args.files_per_trigger,
        max_offsets_per_trigger=args.max_offsets_per_trigger,
        params=params_from(args),
        rules=rules_from(args.rules),
    )
    claim_lake(settings, "stream", reset=args.reset)
    spark = spark_session(settings, "rastro-stream", kafka=args.source == "kafka")
    mode = "drain and stop" if args.once else f"every {args.trigger_seconds}s until Ctrl-C"
    with step(f"Streaming from {args.source} ({mode})"):
        processed = run(spark, settings, opts)
    if processed:
        console.print(
            table("Rows processed per query", ["query", "input rows"], sorted(processed.items()))
        )


def cmd_serving_schema(args: argparse.Namespace) -> None:
    from rastro.serving import apply_schema, connect

    settings = settings_from(args)
    if not settings.pg_dsn:
        console.print("[red]set RASTRO_PG_DSN[/]")
        raise SystemExit(2)
    with connect(settings.pg_dsn) as conn:
        apply_schema(conn)
    console.print("  serving schema applied")


def cmd_publish_serving(args: argparse.Namespace) -> None:
    from rastro.lakeio import read_pandas
    from rastro.serving import apply_schema, connect, upsert_recommendations

    settings = settings_from(args)
    if not settings.pg_dsn:
        console.print("[yellow]RASTRO_PG_DSN not set - skipping the Postgres publish[/]")
        return
    recs = read_pandas(settings, "gold", "infraction_recommendations")
    with (
        step(f"Publishing {len(recs):,} notifications to Postgres"),
        connect(settings.pg_dsn) as conn,
    ):
        apply_schema(conn)
        upsert_recommendations(
            conn, recs, run_id=str(recs["run_id"].iloc[0]) if len(recs) else "empty"
        )


def cmd_bench(args: argparse.Namespace) -> None:
    from rastro.bench import run_benchmark

    rows = run_benchmark(args.people, days=args.days, sample=args.sample, out=Path(args.out))
    console.print(
        table(
            "Online tracer latency (all 5 rules per claim)",
            ["people", "transfers", "ledger build", "claims", "p50", "p95", "max", "max edges"],
            rows,
        )
    )


def cmd_demo(args: argparse.Namespace) -> None:
    """Everything, locally: simulate, lake, distributed trace, quality, marts, evaluation."""
    started = time.perf_counter()
    args.fresh = not args.keep
    args.kafka = False
    args.skip_landing = False
    args.rules = None
    args.where = None
    args.publish_postgres = False
    cmd_simulate(args)
    cmd_lake(args)
    cmd_trace_batch(args)
    cmd_quality(args)
    cmd_marts(args)
    cmd_evaluate(args)
    settings = settings_from(args)
    first = next(iter(_load_online(settings)[1]))
    console.print(
        Panel.fit(
            f"Finished in {time.perf_counter() - started:.0f}s. Next:\n"
            f"  rastro trace {first}            # inspect one claim\n"
            f"  rastro trace {first} --format mermaid\n"
            f"  duckdb {settings.warehouse_path}  # explore the marts\n"
            f"  open {args.out}/evaluation.md",
            title="rastro demo",
        )
    )


# ----------------------------------------------------------------------------- parser


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(prog="rastro", description=__doc__)
    parser.add_argument("--data-dir", help="data directory (default: $RASTRO_DATA_DIR or ./data)")
    parser.add_argument(
        "--lake-format", choices=["parquet", "delta"], help="table format of the lake"
    )
    sub = parser.add_subparsers(dest="command", required=True)

    def command(
        name: str, fn: Callable[[argparse.Namespace], None], help_: str
    ) -> argparse.ArgumentParser:
        p = sub.add_parser(name, help=help_, description=help_)
        p.set_defaults(fn=fn)
        return p

    def simulate_args(p: argparse.ArgumentParser) -> None:
        p.add_argument("--days", type=int, default=3)
        p.add_argument("--people", type=int, default=20_000)
        p.add_argument("--cases", type=int, default=320, help="number of scams")
        p.add_argument("--seed", type=int, default=42)

    p = command("simulate", cmd_simulate, "generate a synthetic Pix world into the landing zone")
    simulate_args(p)
    p.add_argument("--fresh", action="store_true", help="delete the data directory first")
    p.add_argument("--kafka", action="store_true", help="also publish the events to Kafka")
    p.add_argument("--speedup", type=float, help="replay in accelerated real time (e.g. 360)")
    p.add_argument("--skip-landing", action="store_true", help="only publish to Kafka")

    p = command("lake", cmd_lake, "batch medallion pipeline: landing -> bronze -> silver -> gold")
    p.add_argument("--reset", action="store_true", help="delete the lake and checkpoints first")

    p = command(
        "trace-batch", cmd_trace_batch, "trace every claim with the distributed tracer (Spark)"
    )
    add_params(p)
    p.add_argument("--rules", nargs="*", choices=[r.value for r in AllocationRule])
    p.add_argument("--where", help="Spark SQL filter on silver.med_claims")
    p.add_argument("--publish-postgres", action="store_true")

    p = command("trace", cmd_trace, "trace one claim with the online engine (no Spark)")
    p.add_argument("claim_id")
    add_params(p)
    p.add_argument("--rule", default="libr", choices=[r.value for r in AllocationRule])
    p.add_argument("--as-of", help="ISO timestamp; default = when the claim was reported")
    p.add_argument("--top", type=int, default=15)
    p.add_argument("--format", choices=["table", "json", "mermaid"], default="table")

    p = command("claims", cmd_claims, "list claims with the size of their tracking graph")
    p.add_argument("--limit", type=int, default=15)

    command("quality", cmd_quality, "data-quality gates over the lake (exit 1 on failure)")
    command("marts", cmd_marts, "build the DuckDB analytical marts")

    p = command("evaluate", cmd_evaluate, "compare blocking strategies against the ground truth")
    add_params(p)
    p.add_argument("--out", default="reports")
    p.add_argument("--charts", help="where to write the SVG charts (default: --out)")

    p = command("stream", cmd_stream, "Structured Streaming jobs (Kafka or file replay)")
    add_params(p)
    p.add_argument("--source", choices=["files", "kafka"], default="files")
    p.add_argument("--once", action="store_true", help="drain the source and stop (availableNow)")
    p.add_argument("--trigger-seconds", type=int, default=10)
    p.add_argument("--files-per-trigger", type=int, default=1)
    p.add_argument(
        "--max-offsets-per-trigger",
        type=int,
        help="Kafka: cap each micro-batch so the watermark advances between batches",
    )
    p.add_argument("--reset", action="store_true", help="delete the lake and checkpoints first")
    p.add_argument(
        "--rules", nargs="*", default=["libr", "fifo"], choices=[r.value for r in AllocationRule]
    )

    command("serving-schema", cmd_serving_schema, "apply the Postgres serving schema")
    command("publish-serving", cmd_publish_serving, "upsert gold notifications into Postgres")

    p = command("bench", cmd_bench, "latency of the online tracer at several scales")
    p.add_argument("--people", type=int, nargs="+", default=[20_000, 100_000])
    p.add_argument("--days", type=int, default=3)
    p.add_argument("--sample", type=int, default=300)
    p.add_argument("--out", default="reports")

    p = command("demo", cmd_demo, "run the whole pipeline locally, end to end")
    simulate_args(p)
    add_params(p)
    p.add_argument("--keep", action="store_true", help="keep the existing data directory")
    p.add_argument("--out", default="reports")
    p.add_argument("--charts")
    return parser


def main(argv: Sequence[str] | None = None) -> None:
    args = build_parser().parse_args(argv)
    try:
        args.fn(args)
    except KeyboardInterrupt:  # pragma: no cover
        console.print("[yellow]interrupted[/]")
        sys.exit(130)


if __name__ == "__main__":
    main()
