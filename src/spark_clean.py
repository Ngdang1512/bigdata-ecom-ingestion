"""Clean and validate raw e-commerce events with PySpark.

Outputs:
  data/processed/events_clean/   clean Parquet, partitioned by dt
  data/processed/rejected/       rejected rows with rejection_reason
  data/analytics/quality_metrics.json / .csv
"""
from __future__ import annotations

import argparse
import csv
import json
from pathlib import Path
from typing import Any, Dict, List

from pyspark import StorageLevel
from pyspark.sql import DataFrame
from pyspark.sql import functions as F
from pyspark.sql.window import Window

from schemas import EVENT_TYPES, PRODUCT_EVENT_TYPES, RAW_SCHEMA
from spark_common import build_spark, stop_spark

LATE_THRESHOLD_MS = 60 * 60 * 1000


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--input", type=Path, default=Path("data/raw/events_raw"))
    parser.add_argument("--processed", type=Path, default=Path("data/processed"))
    parser.add_argument("--analytics", type=Path, default=Path("data/analytics"))
    parser.add_argument("--format", choices=["parquet", "json"], default="parquet")
    parser.add_argument("--generation-stats", type=Path, default=None)
    parser.add_argument("--master", default="local[*]")
    parser.add_argument("--driver-memory", default="3g")
    parser.add_argument("--shuffle-partitions", type=int, default=16)
    return parser.parse_args()


def read_raw(spark, path: Path, fmt: str) -> DataFrame:
    reader = spark.read.schema(RAW_SCHEMA)
    if fmt == "json":
        return reader.json(str(path))
    return reader.parquet(str(path))


def add_derived_columns(df: DataFrame) -> DataFrame:
    return (
        df.withColumn(
            "event_ts",
            F.to_timestamp(F.from_unixtime(F.col("event_time_ms") / 1000)),
        )
        .withColumn(
            "ingestion_ts",
            F.to_timestamp(F.from_unixtime(F.col("ingestion_time_ms") / 1000)),
        )
        .withColumn("dt", F.date_format("event_ts", "yyyy-MM-dd"))
        .withColumn("event_hour", F.hour("event_ts"))
        .withColumn(
            "ingestion_delay_ms",
            F.col("ingestion_time_ms") - F.col("event_time_ms"),
        )
        .withColumn("is_late", F.col("ingestion_delay_ms") > F.lit(LATE_THRESHOLD_MS))
        .withColumn("gross_amount", F.col("price") * F.col("quantity"))
        .withColumn(
            "net_amount",
            (F.col("price") - F.col("discount")) * F.col("quantity"),
        )
        .withColumn("product_required", F.col("event_type").isin(PRODUCT_EVENT_TYPES))
    )


def add_validation_columns(df: DataFrame) -> DataFrame:
    bad_event_id = F.col("event_id").isNull() | (F.trim(F.col("event_id")) == "")
    bad_user = F.col("user_id").isNull() | (F.trim(F.col("user_id")) == "")
    bad_event_type = ~F.col("event_type").isin(EVENT_TYPES)
    bad_price = F.col("product_required") & (
        F.col("price").isNull() | (F.col("price") <= 0)
    )
    bad_quantity = F.col("product_required") & (
        F.col("quantity").isNull() | (F.col("quantity") <= 0)
    )
    bad_time = (
        F.col("event_time_ms").isNull()
        | (F.col("event_time_ms") <= 0)
        | F.col("ingestion_time_ms").isNull()
        | (F.col("ingestion_time_ms") < F.col("event_time_ms"))
    )
    bad_product = F.col("product_required") & (
        F.col("product_id").isNull()
        | (F.trim(F.col("product_id")) == "")
        | F.col("category").isNull()
        | (F.trim(F.col("category")) == "")
    )
    bad_amount = (
        F.col("product_required")
        & F.col("price").isNotNull()
        & F.col("discount").isNotNull()
        & ((F.col("price") - F.col("discount")) < 0)
    )
    bad_status = F.col("status").isNull() | ~F.col("status").isin(["success", "failed"])
    bad_order = (
        (F.col("event_type") == "purchase")
        & (F.col("status") == "success")
        & (
            F.col("order_id").isNull()
            | (F.trim(F.col("order_id")) == "")
        )
    )

    return (
        df.withColumn("bad_event_id", bad_event_id)
        .withColumn("bad_user", bad_user)
        .withColumn("bad_event_type", bad_event_type)
        .withColumn("bad_price", bad_price)
        .withColumn("bad_quantity", bad_quantity)
        .withColumn("bad_time", bad_time)
        .withColumn("bad_product", bad_product)
        .withColumn("bad_amount", bad_amount)
        .withColumn("bad_status", bad_status)
        .withColumn("bad_order", bad_order)
        .withColumn(
            "rejection_reason",
            F.when(F.col("bad_event_id"), "missing_event_id")
            .when(F.col("bad_user"), "null_user")
            .when(F.col("bad_event_type"), "invalid_event_type")
            .when(F.col("bad_price"), "invalid_price")
            .when(F.col("bad_quantity"), "invalid_quantity")
            .when(F.col("bad_time"), "invalid_time")
            .when(F.col("bad_product"), "missing_product")
            .when(F.col("bad_amount"), "negative_net_amount")
            .when(F.col("bad_status"), "invalid_status")
            .when(F.col("bad_order"), "missing_order_id")
            .otherwise(None),
        )
    )


def collect_counts(df: DataFrame, column: str) -> Dict[str, int]:
    rows = df.groupBy(column).count().collect()
    return {
        (row[column] if row[column] is not None else "null"): int(row["count"])
        for row in rows
    }


def main() -> None:
    args = parse_args()
    args.processed.mkdir(parents=True, exist_ok=True)
    args.analytics.mkdir(parents=True, exist_ok=True)

    spark = build_spark(
        "ecom-clean",
        master=args.master,
        driver_memory=args.driver_memory,
        shuffle_partitions=args.shuffle_partitions,
    )
    try:
        print(f"Reading raw data from {args.input} ({args.format})")
        raw = read_raw(spark, args.input, args.format)
        df = add_derived_columns(raw)

        total_raw = df.count()
        injected_dirty = collect_counts(
            df.filter(F.col("_dirty_reason").isNotNull()), "_dirty_reason"
        )

        window = Window.partitionBy("event_id").orderBy(
            F.col("ingestion_time_ms").desc_nulls_last(),
            F.col("event_time_ms").desc_nulls_last(),
        )
        dedup = (
            df.withColumn("_row_number", F.row_number().over(window))
            .filter(F.col("_row_number") == 1)
            .drop("_row_number")
        )
        dedup.persist(StorageLevel.MEMORY_AND_DISK)
        dedup_count = dedup.count()
        duplicate_rows = total_raw - dedup_count

        validated = add_validation_columns(dedup).withColumn(
            "is_rejected", F.col("rejection_reason").isNotNull()
        )

        flag_columns = [
            "bad_event_id",
            "bad_user",
            "bad_event_type",
            "bad_price",
            "bad_quantity",
            "bad_time",
            "bad_product",
            "bad_amount",
            "bad_status",
            "bad_order",
        ]
        agg_exprs = [
            F.sum(F.when(F.col(name), 1).otherwise(0)).alias(name)
            for name in flag_columns
        ]
        quality_row = validated.agg(
            F.count("*").alias("deduplicated_rows"),
            F.sum(F.when(F.col("is_rejected"), 1).otherwise(0)).alias("rejected_rows"),
            F.sum(F.when(~F.col("is_rejected"), 1).otherwise(0)).alias("clean_rows"),
            *agg_exprs,
        ).first().asDict()

        clean = (
            validated.filter(~F.col("is_rejected"))
            .drop("_dirty_reason", "product_required", "is_rejected", *flag_columns)
        )
        rejected = validated.filter(F.col("is_rejected")).drop("product_required")

        clean_path = args.processed / "events_clean"
        rejected_path = args.processed / "rejected"
        print(f"Writing clean Parquet to {clean_path}")
        clean.write.mode("overwrite").partitionBy("dt").parquet(str(clean_path))
        print(f"Writing rejected rows to {rejected_path}")
        rejected.write.mode("overwrite").parquet(str(rejected_path))

        clean_event_types = collect_counts(clean, "event_type")
        clean_statuses = collect_counts(clean, "status")
        rejection_by_reason = collect_counts(
            validated.filter(F.col("is_rejected")), "rejection_reason"
        )

        clean_bot_events = clean.filter(F.col("is_bot")).count()
        clean_failed_events = clean.filter(F.col("status") == "failed").count()
        clean_late_events = clean.filter(F.col("is_late")).count()
        distinct_users = clean.select("user_id").distinct().count()
        distinct_sessions = clean.select("session_id").distinct().count()
        successful_purchases = clean.filter(
            (F.col("event_type") == "purchase") & (F.col("status") == "success")
        )
        distinct_orders = successful_purchases.select("order_id").distinct().count()
        time_row = clean.agg(
            F.min("event_ts").alias("event_time_min"),
            F.max("event_ts").alias("event_time_max"),
            F.avg("ingestion_delay_ms").alias("avg_ingestion_delay_ms"),
        ).first()

        generation_stats: Dict[str, Any] = {}
        stats_path = args.generation_stats or (args.input.parent / "generation_stats.json")
        if stats_path.exists():
            generation_stats = json.loads(stats_path.read_text(encoding="utf-8"))

        metrics: Dict[str, Any] = {
            "raw_rows": int(total_raw),
            "duplicate_rows_removed": int(duplicate_rows),
            "deduplicated_rows": int(quality_row["deduplicated_rows"]),
            "rejected_rows": int(quality_row["rejected_rows"] or 0),
            "clean_rows": int(quality_row["clean_rows"] or 0),
            "rejection_rate": round(
                (quality_row["rejected_rows"] or 0) / dedup_count, 6
            )
            if dedup_count
            else 0,
            "duplicate_rate": round(duplicate_rows / total_raw, 6) if total_raw else 0,
            "rejection_by_reason": rejection_by_reason,
            "quality_flags": {
                name: int(quality_row[name] or 0) for name in flag_columns
            },
            "clean_event_types": clean_event_types,
            "clean_statuses": clean_statuses,
            "clean_bot_events": int(clean_bot_events),
            "clean_bot_rate": round(clean_bot_events / quality_row["clean_rows"], 6)
            if quality_row["clean_rows"]
            else 0,
            "clean_failed_events": int(clean_failed_events),
            "clean_failed_rate": round(clean_failed_events / quality_row["clean_rows"], 6)
            if quality_row["clean_rows"]
            else 0,
            "clean_late_events": int(clean_late_events),
            "clean_late_rate": round(clean_late_events / quality_row["clean_rows"], 6)
            if quality_row["clean_rows"]
            else 0,
            "distinct_users": int(distinct_users),
            "distinct_sessions": int(distinct_sessions),
            "distinct_orders": int(distinct_orders),
            "event_time_min": str(time_row["event_time_min"]),
            "event_time_max": str(time_row["event_time_max"]),
            "avg_ingestion_delay_ms": round(float(time_row["avg_ingestion_delay_ms"] or 0), 2),
            "injected_dirty_reasons": injected_dirty,
            "generation": generation_stats,
        }

        metrics_path = args.analytics / "quality_metrics.json"
        metrics_path.write_text(
            json.dumps(metrics, ensure_ascii=False, indent=2), encoding="utf-8"
        )

        csv_path = args.analytics / "quality_metrics.csv"
        with csv_path.open("w", encoding="utf-8", newline="") as handle:
            writer = csv.writer(handle)
            writer.writerow(["metric", "value"])
            for key in [
                "raw_rows",
                "duplicate_rows_removed",
                "deduplicated_rows",
                "rejected_rows",
                "clean_rows",
                "rejection_rate",
                "duplicate_rate",
                "clean_bot_rate",
                "clean_failed_rate",
                "clean_late_rate",
                "distinct_users",
                "distinct_sessions",
                "distinct_orders",
                "avg_ingestion_delay_ms",
            ]:
                writer.writerow([key, metrics[key]])
            for key, value in metrics["rejection_by_reason"].items():
                writer.writerow([f"rejection::{key}", value])

        dedup.unpersist()
        print(json.dumps(metrics, ensure_ascii=False, indent=2, default=str))
        print(f"Wrote {metrics_path}")
        print(f"Wrote {clean_path} and {rejected_path}")
    finally:
        stop_spark(spark)


if __name__ == "__main__":
    main()
