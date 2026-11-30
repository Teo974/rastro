# Design notes

How rastro turns a MED claim into ranked infraction notifications, and why each piece is built the way it is. The README has the summary; this is the long version.

- [1. Model](#1-model)
- [2. The tracking graph](#2-the-tracking-graph)
- [3. Allocation: whose money is it?](#3-allocation-whose-money-is-it)
- [4. The distributed tracer](#4-the-distributed-tracer)
- [5. Streaming](#5-streaming)
- [6. Batch layer and orchestration](#6-batch-layer-and-orchestration)
- [7. Data model](#7-data-model)
- [8. Serving and query plans](#8-serving-and-query-plans)
- [9. Evaluation methodology](#9-evaluation-methodology)
- [10. Production hardening](#10-production-hardening)

## 1. Model

A **transfer** is `(ts_us, e2e_id, payer, payee, amount_cents)`. Money is an integer number of centavos; time an integer number of microseconds since the epoch, UTC. Pix amounts arrive as decimal strings (`"1500.00"`) and are converted exactly once, in silver, with a regex guard and a `decimal(15,2)` cast — never through a float.

The ledger order is **total**: `(ts_us, e2e_id)`. Two transfers settled in the same microsecond are ordered by their end-to-end id, so "strictly after" is always well defined and Python tuple comparison, pandas sorting and Spark's binary string comparison agree (end-to-end ids are ASCII).

A **claim** contests one *root* transfer `victim → m1` and is reported at `reported_us`. It is traced against the ledger **as known at a visibility horizon** `as_of` (by default the report time): nothing settled later exists for the tracer.

**Tracking parameters** mirror the four parameters the Banco Central documents for the DICT tracking graph — `MaxHops`, `HopWindow`, `MinTransactionAmount`, `MaxTransactions`.
Defaults : 5 hops (the root is hop 1), 30 minutes (the limit illustrated in the GE-Seg's 2022 MED 2.0 proposal), R$ 10,00, 1,000 transfers.

## 2. The tracking graph

### Definition

Transfers are the vertices of a line graph. Transfer `e'` links to `e` iff

```
e'.payee == e.payer                  the money is in the account e leaves from
e'.key   <  e.key                    strictly later in ledger order
e.ts     <= e'.ts + HopWindow        bounded waiting time in the account
e.ts     <= as_of                    visible
e.amount >= MinTransactionAmount
e.payee  != victim                   refunds are not followed
e'.payee is not terminal             cash-out rails are reached, never expanded
```

The tracking graph is the BFS closure of the root, layer by layer; each transfer keeps the **minimum** hop at which it is reachable. Layers are admitted in ledger order, so when the `MaxTransactions` budget runs out the earliest transfers win and the graph is flagged `truncated` (and expansion stops : a partial layer must not seed the next one).

### Why walks

These are Δ-restless temporal walks: the waiting time at every account is bounded by Δ, and an account may be visited again (`A → B → A → C` is legitimate and common in layering). Casteigts, Himmel, Molter and Zschoche (Algorithmica, 2021) show that *finding restless temporal paths* — walks that never revisit a vertex — is NP-hard even in restricted settings. Walks are what money actually does, and they are a BFS. See [ADR 0002](adr/0002-walks-not-paths.md).

### Complexity

Each account keeps its outgoing transfers sorted in ledger order (`ledger.py`). For an incoming transfer, the candidates are a slice found with two binary searches :
`bisect_right(key)` for "strictly after" and `bisect_right(ts + HopWindow)` for the horizon.
Building the graph is `O(Σ log d(v) + transfers scanned)`, bounded by `MaxTransactions`.

### Terminal accounts

VASPs (and in production, payment facilitators or very large merchants) receive and send millions of unrelated transfers.Expanding through them explodes the graph and attributes everyone's money to the victim. They are *terminal* : the graph reaches them, the allocation treats them as absorbing sinks, and the recommendation is `ESCALATE` (an off-Pix action, e.g. asking the exchange to freeze the crypto position) instead of `BLOCK`.

## 3. Allocation: whose money is it?

The graph names the accounts the money may have reached. To know **how much** to block in each, rastro replays every transfer that touches a non-terminal tracked account, from the root to `as_of`, starting from each account's balance just before the root. Each account keeps its balance and its tainted part under a rule :

| Rule | State | `withdraw(a)` returns the tainted part |
|---|---|---|
| `pro_rata` | `balance, tainted` | `floor(a × tainted / balance)` — the remainder stays at the sender, so conservation is exact in integers |
| `libr` | `balance, tainted` | `max(0, a − (balance − tainted))` — clean money leaves first |
| `fifo` / `lifo` | deque of `[amount, tainted?]` lots | consumed from the oldest / newest end; adjacent lots of the same kind are merged |
| `poison` | `balance, poisoned?` | `a` once poisoned |

Taint moves with transfers **between tracked accounts**; when a tracked account pays an untracked one, the tainted part is accounted as `exited`; paid back to the victim, as `returned`; paid to a terminal account, as `absorbed`. A partially tainted deposit is booked clean part first.

### Invariants

Checked by `tests/test_properties.py` on hundreds of random ledgers :

1. `0 ≤ traced[a] ≤ balance[a]` for every tracked account, and balances equal the ledger's
2. **Conservation** for the four conserving rules : `root = Σ traced + Σ absorbed + exited + returned` — to the centavo
3. **Dominance**: `poison[a] ≥ rule[a]` for every rule and account (a tainted outflow under any rule implies the sender is poisoned)
4. **No gap**: with a complete ledger slice, no withdrawal is ever larger than the balance
5. **Monotonicity** of the graph (without the `MaxTransactions` cut) : more hops, a longer window or a lower minimum amount never lose a transfer

### A worked example

Opening balances: mule `A` R$ 100, mule `B` R$ 50, merchant `C` R$ 1.000. In ledger order :

| t | Transfer | Note |
|---|---|---|
| 1 | V → A R$ 1.000 | the theft (root) |
| 2 | A → B R$ 600 | layering |
| 3 | X → A R$ 200 | clean money from an untracked account |
| 4 | A → C R$ 400 | the mule pays an innocent merchant |

Tainted amount held at the end (R$) :

| Rule | A | B | C (merchant) | Why C differs |
|---|---:|---:|---:|---|
| FIFO | 100,00 | 500,00 | **400,00** | A's oldest money (its own R$ 100) left at t=2; at t=4 only stolen money is old enough |
| pro-rata | 194,81 | 545,45 | **259,74** | at t=4, R$ 454,55 of A's R$ 700,00 is tainted, so 64.9% of the payment is tainted |
| LIFO | 200,00 | 600,00 | **200,00** | the clean R$ 200 received at t=3 leaves first at t=4 |
| LIBR | 300,00 | 500,00 | **200,00** | A spends its own R$ 300 (100 + 200) before the victim's |
| poison | 300,00 | 650,00 | **1.400,00** | the merchant's whole balance |

Every conserving row sums to R$ 1.000,00. The numbers are asserted in `tests/test_allocation.py`.

### Choosing a rule

The PSP chooses; the evaluation quantifies the trade-off. On the synthetic data LIBR recovers the most among conserving rules with the least collateral, because mules forward stolen money but keep their own; it is also the most defensible legally (the account holder is presumed to spend their own money first). LIFO is the worst: it pushes taint downstream into cash-out rails. Pro-rata spreads it into many small notifications.

## 4. The distributed tracer

`spark/trace.py` traces every claim of a batch at once.

**Frontier expansion.** `edges` starts with the roots (hop 1). Each iteration joins the frontier (transfers that brought money into an account) with the transfers table :

```
frontier.account = t.payer
AND t.amount_cents >= MinTransactionAmount
AND (t.ts_us, t.e2e_id) > (frontier.in_ts, frontier.in_e2e)
AND t.ts_us <= least(frontier.in_ts + HopWindow, claim.as_of)
AND t.payee != claim.victim
```

then `dropDuplicates(claim_id, e2e_id)` (several frontier transfers can reach the same outflow) and a `left_anti` join with `edges` (keeps the minimum hop). `row_number()` over `(claim_id ORDER BY ts_us, e2e_id)` against the per-claim remaining budget implements `MaxTransactions` exactly like the online engine. Claims that hit the budget leave the frontier. Every iteration is `localCheckpoint`-ed so the logical plan does not grow with the number of hops.

**Partition pruning.** Before expanding, the batch's date range (earliest root business date to latest `as_of`) is applied as a static filter on `business_date`, the partition column of silver.

**Super-nodes.** Terminal accounts are removed from the frontier with a broadcast `left_anti` join; `MaxTransactions` bounds the rest. In production, the terminal set would also include any account whose out-degree in the window exceeds a threshold (computed in gold).

**Replay.** Per claim, the ledger slice (transfers touching non-terminal tracked accounts since the root) and the accounts' opening balances — the **daily snapshot** of the root's business date plus intraday flows before the root — are cogrouped:

```python
events.groupBy("claim_id").cogroup(accounts.groupBy("claim_id")).applyInPandas(kernel, schema)
```

`kernel` rebuilds the transfers and calls `rastro.tracing.allocate` — the online kernel itself. Both sides are `localCheckpoint`-ed first: they share lineage, and Spark refuses to resolve `claim_id` on a self-cogroup.

**Parity.** `tests/test_spark_pipeline.py::test_distributed_tracer_matches_online_engine`
traces every claim with both engines (budget 1,000 and budget 8, which truncates) and compares
edges with hops, truncation flags, ranks, accounts, actions and amounts, plus each rule's
exited/absorbed totals.

## 5. Streaming

`spark/streaming.py` starts one query per sink, each with its own checkpoint:

| Query | Source → transformation → sink |
|---|---|
| `bronze_pix_transactions` | Kafka → as received → bronze (partitioned by ingest date) |
| `silver_pix_transactions` | Kafka → parse/validate → watermark 10 min → `dropDuplicatesWithinWatermark(e2e_id)` → silver |
| `silver_quarantine` | Kafka → parse/validate → rows with errors → quarantine |
| `gold_mule_alerts` | … deduplicated → ledger entries → 30-min windows sliding every 5 min → append when the watermark closes the window |
| `postgres_mule_alerts` | same windows → `foreachBatch` upsert (only with `RASTRO_PG_DSN`) |
| `trace_claims` | Kafka `med.claims.v1` → `foreachBatch`: persist claims, run the distributed tracer, write notifications, upsert to Postgres |

**Why separate queries.** A slow sink (Postgres) never holds back a fast one (the lake), and
each can be replayed from its own offsets.

**Exactly-once.** File and Delta sinks are exactly-once given the checkpoint. `foreachBatch`
writes are made idempotent by construction: lake writes go to a `batch_id=<n>` partition with
dynamic overwrite (a retried micro-batch rewrites itself), Postgres writes are upserts.

**Late data.** Duplicates arrive within seconds (producer retries), well inside the 10-minute
watermark. An *original* event later than the watermark would be dropped by the stream — and
repaired by the nightly rebuild from bronze, which receives every event unconditionally
([ADR 0004](adr/0004-stream-for-freshness-batch-for-completeness.md)).

**Event time vs. Kafka time.** Records carry the publish time as their Kafka
timestamp; event time (`settled_at`) travels in the payload and drives watermarks. Stamping
records with the simulated event time once made the broker delete a freshly replayed topic:
time-based retention compares `retention.ms` with record timestamps, and the simulated days
were older than the 7-day retention.

**Replay without a broker.** `--source files` reads the landing folder, one hourly file per
micro-batch, through the *same* queries. That is how `tests/test_streaming.py` checks that
streaming and batch agree: same silver, same quarantine, the same alert windows (those closed
by the watermark), the same notifications.

## 6. Batch layer and orchestration

`dags/rastro_daily.py` (Airflow 3, TaskFlow) runs at 03:00 Brasília time:

```
rebuild_lake → quality_gates → retro_trace → { publish_marts, publish_serving }
```

- Tasks shell out to the `rastro` CLI installed in **its own virtualenv** in the image, so
  Airflow's pinned dependencies and Spark's never have to be co-installable.
- `rebuild_lake` and `retro_trace` declare **Assets** (`lake://silver/pix_transactions`,
  `lake://gold/infraction_recommendations`) so downstream DAGs can be data-aware.
- Writes are idempotent (dynamic partition overwrite), so `retries=2` is safe.
- `quality_gates` fails the run before anything is published.

**Quality gates** (`sql/quality/001_lake_checks.sql`, executed by DuckDB over the lake): one
query per check returning the number of offending rows, `error` or `warn` severity. Notable
checks: Pix end-to-end id format, payer ISPB equals the registry's, claims reported after their
root, **snapshot continuity** (each day opens on the previous close) and **money conservation**
(the sum of all balances never changes, because Pix moves money between accounts).

## 7. Data model

| Layer | Table | Grain | Notes |
|---|---|---|---|
| bronze | `pix_transactions`, `med_claims` | one delivered record | payload untouched + topic/partition/offset/published_at |
| silver | `pix_transactions` | one settled transfer | partitioned by `business_date` (Brasília) |
| silver | `quarantine` | one rejected record | `errors` array of rule codes |
| silver | `med_claims`, `accounts`, `opening_balances` | claim / account | registry and balance snapshot from the core banking |
| gold | `account_balances_daily` | account × day | `opening_cents`, `net_cents`, `closing_cents`; dense |
| gold | `mule_alerts` | account × 30-min window | inflow, outflow, counts, pass-through ratio |
| gold | `trace_edges`, `trace_graphs` | claim × transfer / claim | the tracking graphs with hops, size, truncation |
| gold | `infraction_recommendations` | claim × rule × account | rank, action, amount, balance, ISPB, `run_id`, parameters |
| gold | `trace_summary` | claim × rule | traced, absorbed, exited, returned, gap |
| marts | `dim_account`, `dim_psp` | conformed dimensions | |
| marts | `fct_pix_transfer`, `fct_med_claim`, `fct_infraction_recommendation` | facts | |
| marts | `med_rule_comparison`, `psp_workload`, `claims_by_reporting_delay`, `pix_daily`, `mule_alerts_daily` | business questions | |

Every gold trace row carries `run_id`, the JSON of the tracking parameters and `traced_at`:
any notification can be reproduced.

## 8. Serving and query plans

`sql/postgres/001_serving_schema.sql` holds what operational consumers query:
`med.infraction_notification` (primary key `(claim_id, rule, account_id)`),
`risk.mule_alert` (primary key `(account_id, window_start)`) and the `med.claim_exposure` view.

Writes: `COPY` into a temporary table, then one `INSERT … SELECT … ON CONFLICT DO UPDATE`.
Replaying a micro-batch converges to the same state (`tests/test_serving.py`).

Reads: each PSP drains its queue biggest-first. The covering index
`(ispb, rule, amount_cents DESC) INCLUDE (claim_id, account_id, action)` serves it without
touching the heap or sorting — on 100,000 notifications:

```
Limit (actual rows=50 loops=1)
  Buffers: shared hit=4
  ->  Index Only Scan using infraction_notification_psp_queue on infraction_notification
        Index Cond: ((ispb = '91000006'::bpchar) AND (rule = 'libr'::text))
        Heap Fetches: 0
```

The fraud desk's "recent near-perfect pipes" query uses a **partial** index
(`WHERE pass_through_ratio >= 0.95`), which stays small because few windows qualify.

## 9. Evaluation methodology

`rastro evaluate` (`evaluate.py`) replays every claim in report order against the simulator's
ground truth:

- A strategy proposes `(account, amount, action)` triples. `BLOCK`s are applied against the
  account's **real** balance at decision time; a centavo blocked for one claim is unavailable
  to the next (mules are reused across scams). Blocks on mules and collectors count as
  *recovered* (capped at the claim), blocks on everyone else as *collateral*.
- **MED 1.0 baseline:** block up to the claimed amount on the first receiving account only.
- **Freshness:** a pipeline with latency `L` decides at `max(report, root + L)` on a ledger that
  ends `L` before the decision — a claim about money the pipeline has not seen yet waits.
- Sweeps over `HopWindow`, `MaxHops` and the victim's reporting delay.

Caveats: synthetic data; blocks do not change the simulated future (a blocked mule would
otherwise forward less); one global ledger rather than one PSP's partial view.

**The simulator** (`simulator.py`) is a discrete-event loop in ledger order — nobody can pay
more than they hold. Retail traffic follows a Brasília diurnal profile; merchants pay staff and
suppliers; VASPs are busy hubs. Each scam unfolds inside the same loop: the first mule reacts
within minutes and fires a burst of transfers, splits the money (Dirichlet), keeps a 1–5%
commission, sometimes waits hours (evasion), sometimes structures into small transfers,
sometimes buys goods at an innocent merchant; the last layer cashes out through a VASP or a
collector account, which converts to crypto later. Victims report after minutes, hours or a
day. Landing files include at-least-once duplicates and malformed records.

## 10. Production hardening

What this repository deliberately leaves out, and what it would take:

- **Contracts:** Avro or Protobuf with a Schema Registry instead of JSON; compatibility checks
  in CI.
- **One institution's view:** a PSP sees only its customers' legs; inter-PSP hops come from the
  DICT's tracking graph. Feed both into the same `Ledger` slice.
- **Incremental batch:** the nightly rebuild recomputes everything; at bank scale it would
  rebuild only `{{ ds }}` partitions and roll the balance snapshot forward one day.
- **Super-node policy** computed in gold (out-degree in window) rather than a static segment list.
- **Prioritisation:** combine the traced amount with the pass-through alerts, account age and
  the PSP's own scores.
- **Security:** column-level encryption of personal data, LGPD retention policies, IAM
  authentication to MSK (as in `infra/terraform/aws`), secrets from a vault rather than env vars.
- **Observability:** streaming query listeners exported to Prometheus (input rate, processing
  time, state size, rows dropped by watermark), OpenLineage events from Airflow.
