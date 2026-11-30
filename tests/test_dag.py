"""DAG integrity: imports cleanly, the right shape, safe scheduling defaults."""

from __future__ import annotations

from pathlib import Path

import pytest

pytestmark = pytest.mark.airflow

DAGS = Path(__file__).resolve().parents[1] / "dags"


@pytest.fixture(scope="module")
def dag():
    pytest.importorskip("airflow")
    from airflow.dag_processing.dagbag import DagBag

    bag = DagBag(dag_folder=str(DAGS))
    assert bag.import_errors == {}
    return bag.dags["rastro_daily"]  # parsed objects; get_dag() would query the metadata DB


def test_task_graph(dag):
    edges = {(t.task_id, d) for t in dag.tasks for d in t.downstream_task_ids}
    assert edges == {
        ("rebuild_lake", "quality_gates"),
        ("quality_gates", "retro_trace"),
        ("retro_trace", "publish_marts"),
        ("retro_trace", "publish_serving"),
    }


def test_scheduling_is_safe(dag):
    assert dag.catchup is False
    assert dag.max_active_runs == 1
    assert all(t.retries == 2 for t in dag.tasks)


def test_quality_gate_runs_before_anything_is_published(dag):
    upstream = dag.get_task("publish_serving").get_flat_relative_ids(upstream=True)
    assert {"rebuild_lake", "quality_gates", "retro_trace"} <= set(upstream)
