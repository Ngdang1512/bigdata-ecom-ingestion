"""Small helpers to build a reproducible local-mode Spark session."""
from __future__ import annotations

import os
from typing import Optional

from pyspark.sql import SparkSession


def build_spark(
    app_name: str,
    master: str = "local[*]",
    driver_memory: str = "3g",
    shuffle_partitions: int = 16,
) -> SparkSession:
    # Setting PYSPARK_SUBMIT_ARGS before the JVM starts is the reliable way to
    # size the driver when a job is launched with plain ``python``.
    os.environ.setdefault(
        "PYSPARK_SUBMIT_ARGS",
        f"--driver-memory {driver_memory} pyspark-shell",
    )
    os.environ.setdefault("SPARK_LOCAL_IP", "127.0.0.1")

    spark = (
        SparkSession.builder.appName(app_name)
        .master(master)
        .config("spark.driver.memory", driver_memory)
        .config("spark.driver.host", "127.0.0.1")
        .config("spark.driver.bindAddress", "127.0.0.1")
        .config("spark.sql.shuffle.partitions", str(shuffle_partitions))
        .config("spark.sql.adaptive.enabled", "true")
        .config("spark.sql.adaptive.coalescePartitions.enabled", "true")
        .config("spark.sql.parquet.compression.codec", "snappy")
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.ui.showConsoleProgress", "false")
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("WARN")
    return spark


def stop_spark(spark: Optional[SparkSession]) -> None:
    if spark is not None:
        spark.stop()
