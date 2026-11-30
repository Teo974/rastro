"""Postgres serving layer: idempotent upserts from the batch and streaming jobs.

Rows are bulk-loaded with ``COPY`` into a temporary table, then merged with one
``INSERT ... ON CONFLICT DO UPDATE``. Replaying the same micro-batch (a Spark
retry, an Airflow re-run) therefore converges to the same state - the sink is
effectively exactly-once even though delivery is at-least-once.
"""

from __future__ import annotations

import math
from collections.abc import Iterable, Sequence
from importlib import resources
from pathlib import Path
from typing import Any

import pandas as pd


def sql_dir() -> Path:
    packaged = Path(str(resources.files("rastro"))) / "sql"
    return packaged if packaged.exists() else Path(__file__).resolve().parents[2] / "sql"


def connect(dsn: str) -> Any:
    import psycopg

    return psycopg.connect(dsn, autocommit=False)


def apply_schema(conn: Any) -> None:
    for script in sorted((sql_dir() / "postgres").glob("*.sql")):
        conn.execute(script.read_text(encoding="utf-8"))
    conn.commit()


def _merge(
    conn: Any,
    table: str,
    columns: Sequence[str],
    key: Sequence[str],
    rows: Iterable[Sequence[object]],
) -> int:
    tmp = f"tmp_{table.replace('.', '_')}"
    cols = ", ".join(columns)
    updates = ", ".join(f"{c} = EXCLUDED.{c}" for c in columns if c not in key)
    with conn.cursor() as cur:
        cur.execute(f"CREATE TEMP TABLE {tmp} (LIKE {table} INCLUDING DEFAULTS) ON COMMIT DROP")
        with cur.copy(f"COPY {tmp} ({cols}) FROM STDIN") as copy:
            for row in rows:
                copy.write_row(row)
        cur.execute(
            f"INSERT INTO {table} ({cols}) SELECT {cols} FROM {tmp} "
            f"ON CONFLICT ({', '.join(key)}) DO UPDATE SET {updates}, updated_at = now()"
        )
        affected = int(cur.rowcount)
    conn.commit()
    return affected


def _none_if_nan(value: object) -> object:
    return None if value is None or (isinstance(value, float) and math.isnan(value)) else value


RECOMMENDATION_COLUMNS = (
    "claim_id",
    "rule",
    "account_id",
    "ispb",
    "rank",
    "hop",
    "action",
    "amount_cents",
    "balance_cents",
    "run_id",
)


def upsert_recommendations(conn: Any, frame: pd.DataFrame, run_id: str) -> int:
    rows = (
        (
            r["claim_id"],
            r["rule"],
            r["account"],
            _none_if_nan(r["ispb"]),
            int(r["rank"]),
            int(r["hop"]),
            r["action"],
            int(r["amount_cents"]),
            None if _none_if_nan(r["balance_cents"]) is None else int(r["balance_cents"]),
            run_id,
        )
        for r in frame.to_dict(orient="records")
    )
    return _merge(
        conn,
        "med.infraction_notification",
        RECOMMENDATION_COLUMNS,
        ("claim_id", "rule", "account_id"),
        rows,
    )


ALERT_COLUMNS = (
    "account_id",
    "window_start",
    "window_end",
    "inflow_cents",
    "outflow_cents",
    "n_in",
    "n_out",
    "pass_through_ratio",
)


def upsert_mule_alerts(conn: Any, frame: pd.DataFrame) -> int:
    rows = (
        (
            r["account_id"],
            r["window_start"],
            r["window_end"],
            int(r["inflow_cents"]),
            int(r["outflow_cents"]),
            int(r["n_in"]),
            int(r["n_out"]),
            float(r["pass_through_ratio"]),
        )
        for r in frame.to_dict(orient="records")
    )
    return _merge(conn, "risk.mule_alert", ALERT_COLUMNS, ("account_id", "window_start"), rows)
