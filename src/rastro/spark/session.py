"""SparkSession factory: one place for every engine setting."""

from __future__ import annotations

import os
import sys

import pyspark
from pyspark.sql import SparkSession

from rastro.config import Settings


def kafka_package() -> str:
    return f"org.apache.spark:spark-sql-kafka-0-10_2.13:{pyspark.__version__}"


def get_spark(settings: Settings, app_name: str = "rastro", *, kafka: bool = False) -> SparkSession:
    # Workers must run the same interpreter as the driver (venv, devcontainer, CI).
    os.environ.setdefault("PYSPARK_PYTHON", sys.executable)
    os.environ.setdefault("PYSPARK_DRIVER_PYTHON", sys.executable)

    builder = (
        SparkSession.builder.master(settings.spark_master)
        .appName(app_name)
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.sql.shuffle.partitions", str(settings.shuffle_partitions))
        .config("spark.sql.adaptive.enabled", "true")
        .config("spark.sql.sources.partitionOverwriteMode", "dynamic")
        .config("spark.sql.execution.arrow.pyspark.enabled", "true")
        .config("spark.sql.streaming.forceDeleteTempCheckpointLocation", "true")
        .config("spark.ui.showConsoleProgress", "false")
        .config("spark.ui.enabled", os.environ.get("RASTRO_SPARK_UI", "true"))
        .config("spark.driver.memory", os.environ.get("RASTRO_DRIVER_MEMORY", "3g"))
    )
    packages = [kafka_package()] if kafka else []

    if settings.lake_format == "delta":
        from delta import configure_spark_with_delta_pip

        builder = builder.config(
            "spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension"
        ).config(
            "spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog"
        )
        builder = configure_spark_with_delta_pip(builder, extra_packages=packages)
    elif packages:
        builder = builder.config("spark.jars.packages", ",".join(packages))

    spark = builder.getOrCreate()
    spark.sparkContext.setLogLevel(os.environ.get("RASTRO_SPARK_LOG_LEVEL", "WARN"))
    return spark
