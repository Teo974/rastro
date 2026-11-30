"""Shared fixtures. Imports are lazy so that the DAG tests can run in an
environment that only has Airflow installed."""

from __future__ import annotations

import os
import shutil
from collections.abc import Iterator
from pathlib import Path
from typing import Any

import pytest

SRC = Path(__file__).resolve().parents[1] / "src"


@pytest.fixture(scope="session")
def spark() -> Iterator[Any]:
    if shutil.which("java") is None and not os.environ.get("JAVA_HOME"):
        pytest.skip("Spark tests need Java 17+")
    pytest.importorskip("pyspark")
    from rastro.config import Settings
    from rastro.spark.session import get_spark

    os.environ.setdefault("RASTRO_SPARK_UI", "false")
    # Python workers inherit the environment: make `rastro` importable even
    # without an editable install.
    os.environ["PYTHONPATH"] = os.pathsep.join(
        filter(None, [str(SRC), os.environ.get("PYTHONPATH")])
    )
    session = get_spark(Settings(spark_master="local[2]", shuffle_partitions=4), "rastro-tests")
    yield session
    session.stop()


@pytest.fixture(scope="session")
def spark_world() -> Any:
    from rastro.simulator import SimulationConfig, simulate

    return simulate(
        SimulationConfig(
            seed=11, days=2, people=3_000, merchants=60, mules=300, collectors=15, fraud_cases=60
        )
    )


@pytest.fixture(scope="session")
def lake(spark: Any, spark_world: Any, tmp_path_factory: pytest.TempPathFactory) -> tuple[Any, Any]:
    """A lake built by the batch pipeline from a small simulated world."""
    from rastro.config import Settings
    from rastro.simulator import write_landing
    from rastro.spark.lake import build_lake

    settings = Settings(
        data_dir=tmp_path_factory.mktemp("lake"), shuffle_partitions=4, spark_master="local[2]"
    )
    write_landing(spark_world, settings.landing_dir)
    return settings, build_lake(spark, settings)
