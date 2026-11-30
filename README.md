<div align="center">

# rastro

**Following stolen Pix money across mule accounts — MED 2.0 tracking graphs on Kafka, Spark and Airflow**

[![ci](https://github.com/GITHUB_USER/rastro/actions/workflows/ci.yml/badge.svg)](https://github.com/GITHUB_USER/rastro/actions/workflows/ci.yml)
![python](https://img.shields.io/badge/python-3.11%E2%80%933.13-3776ab)
![spark](https://img.shields.io/badge/Spark-4.2-e25a1c)
![kafka](https://img.shields.io/badge/Kafka-4.1%20KRaft-231f20)
![airflow](https://img.shields.io/badge/Airflow-3.4-017cee)
![license](https://img.shields.io/badge/license-MIT-green)

</div>

*rastro* is Portuguese for *trail*. When a Pix fraud victim contests a transfer, the
money has usually already been split across several *contas laranja* (mule accounts).
This project rebuilds the **tracking graph** of the contested transfer, decides **how much
to block on each downstream account** — even when stolen money is mixed with clean money —
and does it **seconds after the claim**, with the same answer in streaming, in batch and
online.

> **Resumo (pt-BR).** O rastro reconstrói o grafo de rastreamento de um Pix contestado no
> MED 2.0 e decide quanto bloquear em cada conta a jusante, inclusive quando o dinheiro
> roubado se mistura com dinheiro lícito. Kafka e Spark Structured Streaming rastreiam cada
> contestação segundos após o registro, o Airflow recalcula tudo à noite a partir do
> lakehouse e o Postgres serve as notificações de infração a cada PSP. Em dados sintéticos,
> seguir o dinheiro além da primeira conta laranja triplica o valor recuperado em relação ao
> MED 1.0 — e um pipeline em lote diário perde quase toda essa vantagem.

---

## The problem

- **Scale.** Pix settled 79.8 billion transfers in 2025 and peaked at 319.7 million in a
  single day on 6 November 2026 [[1]](#references) [[2]](#references).
- **Fraud.** Pix scams cost R$ 4.9 billion in 2024, 70% more than in 2023 [[3]](#references).
- **The old mechanism stopped at the first account.** Under MED 1.0 only the account that
  received the contested transfer could be blocked; on average 9.3% of the contested amount
  was recovered in 2025 [[4]](#references). Scammers split the money across mules within minutes.
- **MED 2.0** (Resolução BCB nº 493/2025, mandatory since 2 February 2026 [[5]](#references))
  follows the money: the DICT builds a *tracking graph* from the root transaction, shaped by
  four parameters — `MaxHops`, `HopWindow`, `MinTransactionAmount`, `MaxTransactions` — and in
  the *interactive flow* each PSP may run its own traces and **its own prioritisation
  algorithm** before sending infraction notifications, each carrying the amount to block
  [[4]](#references) [[6]](#references).

That leaves every bank's data team with four engineering questions, which this repository
answers with running code and measurements:

1. How do you build the graph **correctly** (time-respecting, bounded waiting time) and fast?
2. When stolen and clean money mix in an account, **how much is "the victim's"**?
3. How **fresh** must the ledger be — is a nightly batch good enough?
4. How do you run the same logic **online, in streaming and in batch** without drift?

## Results

Measured on a synthetic Pix world (3 days, 149,643 transfers, 262 MED claims, seed 42) whose
ground truth — which accounts are mules — the pipeline never sees. Full tables:
[`docs/evaluation.md`](docs/evaluation.md).

<picture>
  <source media="(prefers-color-scheme: dark)" srcset="docs/img/strategies-dark.svg">
  <img alt="Recovered share by strategy: MED 1.0 16.8%, MED 2.0 with LIBR 54.4%, FIFO 51.1%, pro-rata 47.5%, LIFO 32.3%; poison 60.0% but freezes 9.7 times the claim in innocent money" src="docs/img/strategies-light.svg">
</picture>

- **Following the money past the first mule recovers 3.2× more** (54.4% vs 16.8%) while
  freezing 2.7% of the claimed amount on innocent accounts. The naive "poison" rule recovers a
  little more but would freeze **9.7×** the stolen amount of innocent people's money.
- **The allocation rule is a policy decision with a measurable price:** LIFO pushes the taint
  downstream into cash-out rails (33.8% reached a VASP), pro-rata spreads it thin
  (8.6 notifications per claim vs 5.2).

<picture>
  <source media="(prefers-color-scheme: dark)" srcset="docs/img/freshness-dark.svg">
  <img alt="Recovered share by pipeline latency: 54.3% at 5 seconds, 52.2% at 5 minutes, 42.1% at 1 hour, 23.7% at 6 hours, 16.8% at 24 hours, equal to the MED 1.0 baseline" src="docs/img/freshness-light.svg">
</picture>

- **Freshness is worth money.** With an hourly batch the same tracer recovers 23% less; with a
  daily batch it is **no better than MED 1.0**. This is why the platform streams.
- **Fast and consistent.** The online tracer answers a claim (graph + five rules) in
  **0.45 ms p50 / 0.99 ms p95** on 150k transfers and **1.6 ms / 2.2 ms** on 750k (2 vCPU,
  Python). The Spark tracer returns **the same notifications to the centavo** for every
  claim — enforced by a parity test.

## Architecture

```mermaid
flowchart LR
  SIM["simulator<br/>synthetic Pix world"] -- "pix.transactions.v1<br/>med.claims.v1" --> K[("Kafka 4.1<br/>KRaft")]
  SIM -. "landing files<br/>(replay without a broker)" .-> LZ[("landing zone")]
  K --> SS["Spark Structured Streaming"]
  LZ --> SS
  SS -- "raw, exactly-once" --> B[("bronze")]
  SS -- "validated · watermark dedup" --> S[("silver")]
  SS -- "pass-through windows" --> MA[("gold · mule alerts")]
  SS -- "claim → trace (foreachBatch)" --> N[("gold · notifications")]
  AF{{"Airflow 3 · nightly"}} --> SB["Spark batch<br/>rebuild · quality gates · retro-trace"]
  B --> SB --> S & N
  N & MA --> PG[("Postgres<br/>serving layer")]
  S & N --> DW[("DuckDB marts")]
  PG --> PSP["PSP work queues"]
  DW --> AN["analysts"]
```

| Layer | Technology | What it does here |
|---|---|---|
| Ingestion | **Kafka 4.1** (KRaft), idempotent producer | `pix.transactions.v1` keyed by end-to-end id, `med.claims.v1` |
| Stream processing | **Spark 4.2 Structured Streaming** | parse + validate, `dropDuplicatesWithinWatermark`, quarantine, sliding-window pass-through alerts, claim-triggered tracing in `foreachBatch` |
| Batch processing | **Spark 4.2** | medallion rebuild, daily balance snapshots, distributed tracer (frontier joins + cogrouped `applyInPandas`) |
| Lake | **Parquet** (default) or **Delta Lake 4.4** | bronze / silver / gold, partitioned by business date, idempotent overwrites |
| Orchestration | **Airflow 3.4** (TaskFlow, Assets) | nightly rebuild → quality gates → retro-trace → publish |
| Serving | **PostgreSQL** | notifications and alerts via `COPY` + `ON CONFLICT` upserts, covering and partial indexes |
| Warehouse | **DuckDB** over the lake files | quality gates (SQL), star-schema facts and business marts |
| Infrastructure | **Docker Compose**, **Terraform** (AWS) | local stack; production blueprint: S3 + KMS, MSK Serverless (IAM), Glue, least-privilege IAM |

## How it works

### 1. The tracking graph is a BFS over *restless temporal walks*

Treat transfers as vertices: transfer `e'` links to `e` when the money `e'` brought into an
account may have left in `e` — same account, strictly later in ledger order,
`e.ts − e'.ts ≤ HopWindow`, `e.amount ≥ MinTransactionAmount`, and never back to the victim.
The tracking graph is the breadth-first closure of the root in that line graph, cut at
`MaxHops` layers and `MaxTransactions` transfers (earliest first, flagged `truncated`).

In temporal-graph terms these are Δ-restless temporal **walks**: walks may revisit an account —
exactly how layering schemes loop money through the same mules. Finding restless *paths* is
NP-hard [[7]](#references); the walk version is a BFS, linear in the transfers scanned. Each
account keeps its transfers in ledger order, so "what left this account in the window after
this transfer arrived" is a binary search. → [`tracing/graph.py`](src/rastro/tracing/graph.py)

### 2. Five answers to "whose money is this?"

The graph says *which* accounts the money reached; it does not say how much of each balance is
stolen once it mixes with the account holder's own money. rastro replays every transfer
touching those accounts and tracks the tainted part of each balance under a rule:

| Rule | Outflows carry… | Origin |
|---|---|---|
| `poison` | everything, once an account is touched (upper bound, not value-conserving) | naive blocking |
| `pro_rata` | the tainted *share* of the balance ("haircut") | blockchain taint analysis |
| `fifo` | the oldest money first | *Clayton's Case* (1816) |
| `lifo` | the newest money first | — |
| `libr` | the holder's own money first; taint shrinks only when the balance dips below it | *Re Hallett's Estate* (1880), lowest intermediate balance rule |

One theft, five answers ([worked example](docs/design.md#a-worked-example) — the
same numbers are asserted in [`tests/test_allocation.py`](tests/test_allocation.py)): a mule
holding R$ 100 receives R$ 1.000 stolen, forwards R$ 600 to another mule, receives R$ 200
clean, then pays R$ 400 to an innocent merchant. The merchant should be frozen for
**R$ 400 (FIFO), R$ 259,74 (pro-rata), R$ 200 (LIFO, LIBR)** — or its whole
**R$ 1.400** balance under poison.

Property-based tests (Hypothesis, 300 random ledgers per property) prove the invariants:
`0 ≤ traced ≤ balance` everywhere, **no centavo created or lost** under the four conserving
rules (`root = held + cashed-out + exited + returned`), poison dominates every rule account by
account, and the graph only grows when a parameter is loosened.

### 3. One kernel, three engines, zero drift

All money is **integer centavos** and all time **integer microseconds**: no floats, so
Python and Spark agree bit for bit.

- **Online** ([`tracing/engine.py`](src/rastro/tracing/engine.py)) — an in-memory per-account
  index over silver; ~0.5 ms per claim. Used by the CLI and the evaluation.
- **Distributed batch** ([`spark/trace.py`](src/rastro/spark/trace.py)) — all claims expand
  together, one hop per iteration: frontier ⋈ transfers on the account with a time-range
  condition, `left_anti` against what was already discovered (keeps the minimum hop), a window
  function enforces `MaxTransactions` in ledger order, `localCheckpoint` keeps the plan flat.
  Each claim's ledger slice and opening balances (daily snapshot + intraday flows) are
  *cogrouped* and handed to **the same Python allocation kernel** in `applyInPandas`.
- **Streaming** ([`spark/streaming.py`](src/rastro/spark/streaming.py)) — claims arriving on
  Kafka are traced in `foreachBatch` by the distributed tracer.

`tests/test_spark_pipeline.py` traces every claim both ways — with and without truncation — and
requires identical graphs, hops, ranks and amounts.

### 4. Streaming for freshness, batch for completeness

| Concern | Streaming path | Nightly batch path (Airflow) |
|---|---|---|
| Duplicates (at-least-once delivery) | `dropDuplicatesWithinWatermark` on the end-to-end id | window `row_number()` over the full day |
| Late events | dropped after a 10-minute watermark | **repaired**: silver is rebuilt from the complete bronze copy |
| Bad records | quarantine table with machine-readable reasons | same transformation code |
| Lake writes | exactly-once (checkpoint + sink commit protocol) | idempotent dynamic partition overwrite |
| Postgres writes | at-least-once + idempotent upsert = exactly-once state | same upsert |
| Claims | traced seconds after they arrive | re-traced on the complete ledger |

Quality gates run between the rebuild and anything being published: uniqueness, Pix
end-to-end id format, referential integrity, no overdraft, snapshot continuity and **money
conservation** (transfers move money; the system total never changes) —
[`sql/quality`](sql/quality/001_lake_checks.sql).

## A real trace

`rastro trace MED-20261102-00077 --format mermaid` — a R$ 8.446,19 scam reported 12 minutes
later. Four layers, two VASPs, one innocent merchant (the mule bought something for R$ 12,52):

```mermaid
flowchart LR
  A1275673(["victim<br/>A1275673"])
  A1362419["A1362419<br/><b>block R$ 564,88</b>"]:::hit
  A9488374["A9488374<br/><b>block R$ 516,23</b>"]:::hit
  A3808317["A3808317<br/><b>block R$ 189,71</b>"]:::hit
  A4844611("A4844611 · merchant<br/><b>block R$ 12,52</b>"):::hit
  A6876364["A6876364<br/><b>block R$ 398,30</b>"]:::hit
  A7913668["A7913668<br/><b>block R$ 1.011,67</b>"]:::hit
  A9003930["A9003930<br/><b>block R$ 156,93</b>"]:::hit
  A7030305["A7030305<br/><b>block R$ 2.940,47</b>"]:::hit
  A4921055{{"A4921055 · vasp"}}
  A3313619{{"A3313619 · vasp<br/><b>escalate R$ 2.655,48</b>"}}:::hit
  A1275673 -- "R$ 8.446,19" --> A1362419
  A1362419 -- "R$ 3.674,29" --> A9488374
  A1362419 -- "R$ 4.540,15" --> A3808317
  A1362419 -- "R$ 12,52" --> A4844611
  A3808317 -- "R$ 3.435,04" --> A6876364
  A3808317 -- "R$ 1.011,67" --> A7913668
  A9488374 -- "R$ 3.600,40" --> A9003930
  A6876364 -- "R$ 3.355,75" --> A7030305
  A7913668 -- "R$ 979,05" --> A4921055
  A9003930 -- "R$ 2.819,69" --> A3313619
  A9003930 -- "R$ 715,56" --> A3313619
  classDef hit stroke-width:3px
```

Under LIBR, R$ 5.790,71 can still be blocked on eight accounts, R$ 2.655,48 must be escalated
off-Pix, and the merchant is asked for R$ 12,52 instead of its R$ 6.460,18 balance. Note
`A4921055`: the mule paid that VASP with its *own* money first, so LIBR sends nothing there.

## Run it

**VS Code + Dev Container (recommended, any OS).** Open the folder, run *Dev Containers:
Reopen in Container*. You get Python 3.12, Java 17, Kafka and Postgres on the same network.
Then run the task **rastro: demo** (or `rastro demo` in the terminal).

**Local (Linux, macOS, WSL2).** Python 3.11–3.13 and Java 17 or 21:

```bash
make setup     # .venv + every extra
make demo      # simulate → lake → distributed trace → quality → marts → evaluation (~1 min)
rastro claims                                    # pick a claim
rastro trace MED-20261102-00077                  # ranked notifications, all five rules
duckdb data/warehouse/rastro.duckdb "from marts.med_rule_comparison"
```

**Full stack (Docker).**

```bash
make up            # Kafka (KRaft) + Postgres, topics created
make stream-kafka  # replays 3 simulated days into Kafka at 720× while Spark streams them
psql postgresql://rastro:rastro@localhost:5432/rastro -c "table med.claim_exposure limit 10"
make up-airflow    # Airflow on http://localhost:8080 — DAG rastro_daily
```

| Command | What it runs |
|---|---|
| `rastro simulate [--kafka --speedup 720]` | synthetic world → landing files (and Kafka) |
| `rastro lake` | Spark batch: bronze → silver → gold |
| `rastro stream --source kafka\|files [--once] [--reset]` | Structured Streaming jobs |
| `rastro trace-batch [--publish-postgres]` | distributed tracer for every claim |
| `rastro trace <claim> [--format table\|json\|mermaid]` | online tracer for one claim |
| `rastro quality` / `rastro marts` | DuckDB quality gates / marts |
| `rastro evaluate` / `rastro bench` | strategy evaluation / latency benchmark |

Tracking parameters are flags everywhere: `--max-hops 5 --hop-window 30m --min-amount 10 --max-transactions 1000`.

## Tests

`make test` (fast, no Java) · `make test-all` (everything; Postgres tests need `RASTRO_TEST_PG_DSN`).

| Suite | Proves |
|---|---|
| `test_graph.py` | temporal semantics: windows, ties, hops, budget, cycles, terminal accounts, visibility |
| `test_allocation.py` | the worked example for all five rules, to the centavo |
| `test_properties.py` | conservation, bounds, dominance and monotonicity on random ledgers (Hypothesis) |
| `test_spark_pipeline.py` | silver == settled ledger, snapshots, alerts, **Spark tracer == online tracer** |
| `test_streaming.py` | Structured Streaming replay == batch: dedup across micro-batches, quarantine, alerts, traces |
| `test_serving.py` | idempotent upserts; the PSP queue query is an index-only scan |
| `test_kafka_io.py` | events published in event-time order by an idempotent producer, keyed for dedup |
| `test_warehouse_and_evaluation.py` | quality gates catch a corruption; marts; evaluation sanity; SVG charts |
| `test_dag.py` | Airflow DAG imports and shape (quality gate before any publish) |

CI ([`ci.yml`](.github/workflows/ci.yml)) runs lint (ruff), strict typing (mypy), the full
suite with Java and Postgres, and the DAG checks. [`integration.yml`](.github/workflows/integration.yml)
(manual) runs the Docker stack end to end — Kafka → Spark → **Delta Lake** → Postgres — builds
the Airflow image and validates the Terraform blueprint.

## Repository layout

```
src/rastro/
  domain.py            money in centavos, time in µs, MED 2.0 parameters, results
  ledger.py            per-account index: window queries and balances in O(log n)
  tracing/             graph.py (BFS) · allocation.py (five rules) · engine.py (online)
  spark/               transforms (shared batch/stream) · lake · trace (distributed) · streaming · jobs
  simulator.py         synthetic Pix world with mule networks and ground truth
  serving.py           Postgres upserts          warehouse.py   DuckDB gates and marts
  evaluate.py          strategies vs ground truth  charts.py     README charts (SVG)
  cli.py               `rastro` entry point
sql/                   postgres/ (serving DDL) · quality/ (gates) · marts/ (star schema + marts)
dags/                  Airflow 3 DAG
infra/terraform/aws/   S3 + KMS lake, Glue catalog, MSK Serverless, IAM
docs/                  design.md (deep dive) · adr/ (decisions) · evaluation.md
```

## Design decisions

- [ADR 0001](docs/adr/0001-integer-money-and-time.md) — integer centavos and microseconds, everywhere
- [ADR 0002](docs/adr/0002-walks-not-paths.md) — trace restless walks, not paths
- [ADR 0003](docs/adr/0003-one-kernel-two-engines.md) — one allocation kernel for online, Spark and streaming
- [ADR 0004](docs/adr/0004-stream-for-freshness-batch-for-completeness.md) — stream for freshness, batch for completeness
- [ADR 0005](docs/adr/0005-parquet-default-delta-optional.md) — Parquet by default, Delta Lake as a flag

## Limits and next steps

- **Synthetic data.** Mule behaviour follows public reporting on Pix scams but the numbers
  above are properties of the simulator, not of any bank. Blocks do not feed back into the
  simulated future.
- **One institution's view.** A real PSP sees only its own customers' legs; cross-PSP hops come
  from the DICT's tracking graph. The engine takes any ledger slice, so it applies to both.
- **Next:** feed the pass-through alerts into the prioritisation score; incremental (per-day)
  batch builds; Avro + Schema Registry for the topics; OpenLineage from the Airflow tasks.

## References

1. Metrópoles, citing Banco Central do Brasil — [Pix bate recorde em 2025 e movimenta R$ 35,4 trilhões](https://metropoles.com/brasil/pix-bate-recorde-em-2025-e-movimenta-r-354-trilhoes) (Feb 2026).
2. Agência Gov / Banco Central — [Pix completa 6 anos e supera 1 bilhão de chaves cadastradas](https://agenciagov.ebc.com.br/noticias/202611/pix-celebra-6-anos-como-motor-de-inclusao-e-eficiencia-financeira-em-todo-o-brasil) (Nov 2026).
3. Canaltech, citing BCB data obtained by *O Estado de S. Paulo* — [Pix mais seguro: nova regra de reembolso vira obrigatória em fevereiro](https://canaltech.com.br/mercado/pix-mais-seguro-nova-regra-de-reembolso-vira-obrigatoria-em-fevereiro/).
4. Banco Central do Brasil — [Circuito Pix, Dia 1: Aprimoramentos no MED ("MED 2.0")](https://www.bcb.gov.br/content/estabilidadefinanceira/pix/MED/MED_2-0_Circuito_Pix-Dia_1.pdf) (Oct 2025).
5. Agência Brasil — [Novas regras de segurança do Pix entram em vigor](https://agenciabrasil.ebc.com.br/economia/noticia/2026-02/novas-regras-de-seguranca-do-pix-entram-em-vigor-veja-mudancas) (Feb 2026).
6. Banco Central do Brasil — [API do DICT, changelog](https://www.bcb.gov.br/content/estabilidadefinanceira/pix/changelog.html) (`TrackingGraphParameters.MaxHops`, `FundsRecovery`).
7. A. Casteigts, A.-S. Himmel, H. Molter, P. Zschoche — [Finding Temporal Paths Under Waiting Time Constraints](https://link.springer.com/article/10.1007/s00453-021-00831-w), *Algorithmica* 83 (2021).

Not affiliated with the Banco Central do Brasil or any financial institution. Institution codes
and account numbers are fictional.
