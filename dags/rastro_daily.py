"""
### rastro_daily - the batch layer of the MED 2.0 platform

The streaming job traces claims within seconds, on whatever the ledger holds at
that moment. Every night this DAG recomputes the day from the complete bronze
copy and corrects the record:

1. **rebuild_lake** - bronze -> silver -> gold, idempotent (dynamic partition overwrite);
   repairs events the stream dropped for arriving after its watermark.
2. **quality_gates** - SQL checks over the lake (uniqueness, formats, referential
   integrity, money conservation, snapshot continuity). Any *error* fails the run
   before a single number is published.
3. **retro_trace** - re-traces every claim with the distributed tracer on the
   complete ledger ("late data correction").
4. **publish_marts** / **publish_serving** - DuckDB marts for analysts, Postgres
   upserts for the PSP work queues.

Tasks shell out to the `rastro` CLI installed in its own virtualenv in the image,
so Airflow's dependencies and Spark's never have to agree.
"""

from __future__ import annotations

import os

import pendulum
from airflow.sdk import Asset, dag, task

RASTRO = os.environ.get("RASTRO_BIN", "rastro")

SILVER_TRANSACTIONS = Asset("lake://silver/pix_transactions")
GOLD_NOTIFICATIONS = Asset("lake://gold/infraction_recommendations")


@dag(
    dag_id="rastro_daily",
    schedule="0 3 * * *",  # 03:00 Brasilia time, once the business day is closed
    start_date=pendulum.datetime(2026, 11, 1, tz="America/Sao_Paulo"),
    catchup=False,
    max_active_runs=1,
    default_args={
        "owner": "data-platform",
        "retries": 2,
        "retry_delay": pendulum.duration(minutes=5),
    },
    tags=["pix", "med", "lakehouse"],
    doc_md=__doc__,
)
def rastro_daily() -> None:
    @task.bash(outlets=[SILVER_TRANSACTIONS])
    def rebuild_lake() -> str:
        return f"{RASTRO} lake"

    @task.bash
    def quality_gates() -> str:
        return f"{RASTRO} quality"

    @task.bash(outlets=[GOLD_NOTIFICATIONS])
    def retro_trace() -> str:
        return f"{RASTRO} trace-batch --max-hops 5 --hop-window 30m --min-amount 10"

    @task.bash
    def publish_marts() -> str:
        return f"{RASTRO} marts"

    @task.bash
    def publish_serving() -> str:
        return f"{RASTRO} publish-serving"

    traced = rebuild_lake() >> quality_gates() >> retro_trace()
    traced >> [publish_marts(), publish_serving()]


rastro_daily()
