"""Postgres serving layer: idempotent upserts and the PSP work-queue query plan."""

from __future__ import annotations

import os
from datetime import UTC, datetime

import pandas as pd
import pytest

pytestmark = pytest.mark.postgres

DSN = os.environ.get("RASTRO_TEST_PG_DSN")


@pytest.fixture
def conn():
    if not DSN:
        pytest.skip("set RASTRO_TEST_PG_DSN to run Postgres tests")
    pytest.importorskip("psycopg")
    from rastro.serving import apply_schema, connect

    with connect(DSN) as c:
        apply_schema(c)
        c.execute("TRUNCATE med.infraction_notification, risk.mule_alert")
        c.commit()
        yield c


def recommendations(amount: int) -> pd.DataFrame:
    return pd.DataFrame(
        {
            "claim_id": ["MED-1", "MED-1"],
            "rule": ["libr", "libr"],
            "rank": [1, 2],
            "account": ["A1", "A2"],
            "ispb": ["91000006", "91000007"],
            "hop": [1, 2],
            "action": ["BLOCK", "ESCALATE"],
            "amount_cents": [amount, 500],
            "balance_cents": [amount * 2, None],
        }
    )


def test_replaying_a_batch_converges_to_the_same_state(conn):
    from rastro.serving import upsert_recommendations

    upsert_recommendations(conn, recommendations(10_000), run_id="r1")
    upsert_recommendations(conn, recommendations(10_000), run_id="r1")  # retry
    upsert_recommendations(conn, recommendations(12_345), run_id="r2")  # re-trace
    rows = conn.execute(
        "SELECT account_id, amount_cents, run_id FROM med.infraction_notification "
        "ORDER BY account_id"
    ).fetchall()
    assert rows == [("A1", 12_345, "r2"), ("A2", 500, "r2")]
    exposure = conn.execute(
        "SELECT notifications, blockable_cents, escalated_cents FROM med.claim_exposure"
    ).fetchone()
    assert exposure == (2, 12_345, 500)


def test_mule_alert_windows_are_upserted(conn):
    from rastro.serving import upsert_mule_alerts

    start = datetime(2026, 11, 2, 12, 0, tzinfo=UTC)
    alert = pd.DataFrame(
        {
            "account_id": ["A9"],
            "window_start": [start],
            "window_end": [start.replace(minute=30)],
            "inflow_cents": [100_000],
            "outflow_cents": [97_000],
            "n_in": [1],
            "n_out": [3],
            "pass_through_ratio": [0.97],
        }
    )
    upsert_mule_alerts(conn, alert)
    alert.loc[0, ["outflow_cents", "n_out", "pass_through_ratio"]] = [99_000, 4, 0.99]
    upsert_mule_alerts(conn, alert)
    assert conn.execute("SELECT count(*), max(n_out) FROM risk.mule_alert").fetchone() == (1, 4)


def test_psp_work_queue_is_an_index_only_scan(conn):
    from rastro.serving import upsert_recommendations

    frame = pd.concat(
        [recommendations(1_000 + i).assign(claim_id=f"MED-{i}") for i in range(2_000)],
        ignore_index=True,
    )
    upsert_recommendations(conn, frame, run_id="bulk")
    conn.commit()
    conn.autocommit = True  # VACUUM cannot run inside a transaction
    conn.execute("VACUUM ANALYZE med.infraction_notification")
    conn.execute("SET enable_seqscan = off")  # tiny table: make the planner show its index choice
    plan = "\n".join(
        r[0]
        for r in conn.execute(
            "EXPLAIN SELECT claim_id, account_id, action, amount_cents "
            "FROM med.infraction_notification WHERE ispb = '91000006' AND rule = 'libr' "
            "ORDER BY amount_cents DESC LIMIT 50"
        )
    )
    assert "Index Only Scan using infraction_notification_psp_queue" in plan
