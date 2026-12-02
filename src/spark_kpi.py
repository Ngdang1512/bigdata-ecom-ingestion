"""Compute business KPIs on the cleaned event dataset with Spark SQL."""
from __future__ import annotations

import argparse
import json
from pathlib import Path
from typing import Any, Dict, List

from pyspark import StorageLevel
from pyspark.sql import DataFrame
from pyspark.sql import functions as F
from pyspark.sql.types import DoubleType, LongType, StringType, StructField, StructType

from spark_common import build_spark, stop_spark


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--processed", type=Path, default=Path("data/processed"))
    parser.add_argument("--analytics", type=Path, default=Path("data/analytics"))
    parser.add_argument("--master", default="local[*]")
    parser.add_argument("--driver-memory", default="3g")
    parser.add_argument("--shuffle-partitions", type=int, default=16)
    return parser.parse_args()


def write_csv(df: DataFrame, path: Path) -> None:
    pdf = df.toPandas()
    pdf.to_csv(path, index=False)
    print(f"Wrote {path} ({len(pdf)} rows)")


def safe_float(value: Any) -> float:
    if value is None:
        return 0.0
    return round(float(value), 2)


def safe_int(value: Any) -> int:
    if value is None:
        return 0
    return int(value)


def main() -> None:
    args = parse_args()
    args.analytics.mkdir(parents=True, exist_ok=True)

    spark = build_spark(
        "ecom-kpi",
        master=args.master,
        driver_memory=args.driver_memory,
        shuffle_partitions=args.shuffle_partitions,
    )
    try:
        clean = spark.read.parquet(str(args.processed / "events_clean"))
        clean.persist(StorageLevel.MEMORY_AND_DISK)

        # Business traffic excludes bots for funnel/revenue metrics.
        base = clean.filter(~F.col("is_bot")).persist(StorageLevel.MEMORY_AND_DISK)
        success_purchases = base.filter(
            (F.col("event_type") == "purchase") & (F.col("status") == "success")
        ).persist(StorageLevel.MEMORY_AND_DISK)

        sessions = (
            base.groupBy("session_id")
            .agg(
                F.first("user_id", ignorenulls=True).alias("user_id"),
                F.first("device", ignorenulls=True).alias("device"),
                F.first("city", ignorenulls=True).alias("city"),
                F.first("user_type", ignorenulls=True).alias("user_type"),
                F.first("referrer", ignorenulls=True).alias("referrer"),
                F.min("event_ts").alias("session_start"),
                F.max("event_ts").alias("session_end"),
                F.count("*").alias("events"),
                F.max(F.when(F.col("event_type") == "view_product", 1).otherwise(0)).alias("has_view"),
                F.max(F.when(F.col("event_type") == "add_to_cart", 1).otherwise(0)).alias("has_cart"),
                F.max(F.when(F.col("event_type") == "checkout", 1).otherwise(0)).alias("has_checkout"),
                F.max(
                    F.when(
                        (F.col("event_type") == "checkout") & (F.col("status") == "success"),
                        1,
                    ).otherwise(0)
                ).alias("has_checkout_success"),
                F.max(
                    F.when(
                        (F.col("event_type") == "purchase") & (F.col("status") == "success"),
                        1,
                    ).otherwise(0)
                ).alias("has_purchase_success"),
                F.max(
                    F.when(
                        (F.col("event_type") == "purchase") & (F.col("status") == "failed"),
                        1,
                    ).otherwise(0)
                ).alias("has_purchase_failed"),
                F.max(F.when(F.col("event_type") == "search", 1).otherwise(0)).alias("has_search"),
            )
            .withColumn(
                "duration_s",
                F.unix_timestamp("session_end") - F.unix_timestamp("session_start"),
            )
            .withColumn(
                "abandoned",
                F.when(
                    (F.col("has_cart") == 1) & (F.col("has_purchase_success") == 0), 1
                ).otherwise(0),
            )
            .persist(StorageLevel.MEMORY_AND_DISK)
        )

        clean_rows = clean.count()
        total_events = base.count()
        sessions_count = sessions.count()
        users_count = base.select("user_id").distinct().count()
        purchase_sessions = sessions.filter(F.col("has_purchase_success") == 1).count()
        orders_count = success_purchases.select("order_id").distinct().count()
        gmv = success_purchases.agg(F.sum("net_amount")).first()[0] or 0

        cart_sessions = sessions.filter(F.col("has_cart") == 1).count()
        abandoned_sessions = sessions.filter(F.col("abandoned") == 1).count()

        user_orders = success_purchases.groupBy("user_id").agg(
            F.countDistinct("order_id").alias("orders")
        )
        purchasing_users = user_orders.count()
        repeat_users = user_orders.filter(F.col("orders") >= 2).count()

        duration_row = sessions.agg(
            F.avg("duration_s").alias("avg_s"),
            F.percentile_approx("duration_s", 0.5).alias("p50_s"),
            F.percentile_approx("duration_s", 0.95).alias("p95_s"),
        ).first()

        # Funnel (session-based).
        funnel_steps = [
            ("view_product", "has_view"),
            ("add_to_cart", "has_cart"),
            ("checkout", "has_checkout"),
            ("purchase_success", "has_purchase_success"),
        ]
        funnel_rows: List[Dict[str, Any]] = []
        previous_count = sessions_count
        first_count = None
        for label, column in funnel_steps:
            count = sessions.filter(F.col(column) == 1).count()
            if first_count is None:
                first_count = count
            funnel_rows.append(
                {
                    "step": label,
                    "sessions": int(count),
                    "rate_from_previous": round(count / previous_count, 4)
                    if previous_count
                    else 0.0,
                    "rate_from_view": round(count / first_count, 4) if first_count else 0.0,
                }
            )
            previous_count = count
        funnel_df = spark.createDataFrame(
            funnel_rows,
            schema=StructType(
                [
                    StructField("step", StringType(), False),
                    StructField("sessions", LongType(), False),
                    StructField("rate_from_previous", DoubleType(), False),
                    StructField("rate_from_view", DoubleType(), False),
                ]
            ),
        )

        bot_events = clean.filter(F.col("is_bot")).count()
        bot_sessions = clean.filter(F.col("is_bot")).select("session_id").distinct().count()
        failed_events = clean.filter(F.col("status") == "failed").count()
        failed_purchases = clean.filter(
            (F.col("event_type") == "purchase") & (F.col("status") == "failed")
        )
        failed_gmv = failed_purchases.agg(F.sum("net_amount")).first()[0] or 0
        late_events = clean.filter(F.col("is_late")).count()
        avg_delay = clean.agg(F.avg("ingestion_delay_ms")).first()[0] or 0
        date_row = clean.agg(F.min("dt").alias("date_min"), F.max("dt").alias("date_max")).first()

        summary: Dict[str, Any] = {
            "clean_events": int(clean_rows),
            "business_events": int(total_events),
            "users": int(users_count),
            "sessions": int(sessions_count),
            "purchase_sessions": int(purchase_sessions),
            "orders": int(orders_count),
            "gmv_vnd": safe_float(gmv),
            "aov_vnd": safe_float(gmv / orders_count) if orders_count else 0.0,
            "gmv_per_user_vnd": safe_float(gmv / users_count) if users_count else 0.0,
            "conversion_rate": round(purchase_sessions / sessions_count, 4)
            if sessions_count
            else 0.0,
            "cart_abandonment_rate": round(abandoned_sessions / cart_sessions, 4)
            if cart_sessions
            else 0.0,
            "repeat_purchase_rate": round(repeat_users / purchasing_users, 4)
            if purchasing_users
            else 0.0,
            "avg_events_per_session": round(total_events / sessions_count, 2)
            if sessions_count
            else 0.0,
            "avg_session_duration_s": safe_float(duration_row["avg_s"]),
            "p50_session_duration_s": safe_float(duration_row["p50_s"]),
            "p95_session_duration_s": safe_float(duration_row["p95_s"]),
            "bot_events": int(bot_events),
            "bot_sessions": int(bot_sessions),
            "bot_event_share": round(bot_events / clean_rows, 4) if clean_rows else 0.0,
            "failed_events": int(failed_events),
            "failed_event_share": round(failed_events / clean_rows, 4) if clean_rows else 0.0,
            "failed_purchase_gmv_vnd": safe_float(failed_gmv),
            "late_events": int(late_events),
            "late_event_share": round(late_events / clean_rows, 4) if clean_rows else 0.0,
            "avg_ingestion_delay_ms": safe_float(avg_delay),
            "date_min": str(date_row["date_min"]) if date_row["date_min"] is not None else None,
            "date_max": str(date_row["date_max"]) if date_row["date_max"] is not None else None,
        }

        summary_path = args.analytics / "kpi_summary.json"
        summary_path.write_text(
            json.dumps(summary, ensure_ascii=False, indent=2), encoding="utf-8"
        )
        summary_csv = spark.createDataFrame(
            [(key, str(value)) for key, value in summary.items()],
            schema=StructType(
                [
                    StructField("metric", StringType(), False),
                    StructField("value", StringType(), False),
                ]
            ),
        )
        write_csv(summary_csv, args.analytics / "kpi_summary.csv")
        write_csv(funnel_df, args.analytics / "funnel.csv")

        # Revenue dimensions.
        def revenue_by(column: str, name: str, limit: int = 50) -> None:
            df = (
                success_purchases.groupBy(column)
                .agg(
                    F.sum("net_amount").alias("gmv_vnd"),
                    F.sum("quantity").alias("units"),
                    F.countDistinct("order_id").alias("orders"),
                    F.count("*").alias("purchase_events"),
                )
                .withColumn("gmv_share", F.col("gmv_vnd") / F.lit(float(gmv) or 1.0))
                .orderBy(F.col("gmv_vnd").desc())
                .limit(limit)
            )
            write_csv(df, args.analytics / f"revenue_by_{name}.csv")

        for column, name in [
            ("category", "category"),
            ("city", "city"),
            ("device", "device"),
            ("user_type", "user_type"),
            ("payment_method", "payment_method"),
            ("referrer", "referrer"),
        ]:
            revenue_by(column, name)

        daily_traffic = base.groupBy("dt").agg(
            F.count("*").alias("events"),
            F.countDistinct("session_id").alias("sessions"),
            F.countDistinct("user_id").alias("users"),
        )
        daily_revenue = success_purchases.groupBy("dt").agg(
            F.sum("net_amount").alias("gmv_vnd"),
            F.countDistinct("order_id").alias("orders"),
        )
        daily = (
            daily_traffic.join(daily_revenue, on="dt", how="left")
            .fillna({"gmv_vnd": 0, "orders": 0})
            .orderBy("dt")
        )
        write_csv(daily, args.analytics / "daily_metrics.csv")

        hourly_traffic = base.groupBy("event_hour").agg(
            F.count("*").alias("events"),
            F.countDistinct("session_id").alias("sessions"),
        )
        hourly_revenue = success_purchases.groupBy("event_hour").agg(
            F.sum("net_amount").alias("gmv_vnd"),
            F.countDistinct("order_id").alias("orders"),
        )
        hourly = (
            hourly_traffic.join(hourly_revenue, on="event_hour", how="left")
            .fillna({"gmv_vnd": 0, "orders": 0})
            .orderBy("event_hour")
        )
        write_csv(hourly, args.analytics / "hourly_metrics.csv")

        views = base.filter(F.col("event_type") == "view_product").groupBy(
            "product_id", "category"
        ).agg(F.count("*").alias("views"))
        purchases = success_purchases.groupBy("product_id", "category").agg(
            F.sum("net_amount").alias("gmv_vnd"),
            F.sum("quantity").alias("units"),
            F.countDistinct("order_id").alias("orders"),
        )
        top_products = (
            purchases.join(views, on=["product_id", "category"], how="left")
            .fillna({"views": 0})
            .orderBy(F.col("gmv_vnd").desc())
            .limit(20)
        )
        write_csv(top_products, args.analytics / "top_products.csv")

        # Cart abandonment by dimension.
        def abandonment_by(column: str, name: str) -> None:
            df = (
                sessions.filter(F.col("has_cart") == 1)
                .groupBy(column)
                .agg(
                    F.count("*").alias("cart_sessions"),
                    F.sum("abandoned").alias("abandoned_sessions"),
                )
                .withColumn(
                    "abandonment_rate",
                    F.col("abandoned_sessions") / F.col("cart_sessions"),
                )
                .orderBy(F.col("abandonment_rate").desc())
            )
            write_csv(df, args.analytics / f"cart_abandonment_by_{name}.csv")

        for column, name in [("device", "device"), ("city", "city"), ("user_type", "user_type")]:
            abandonment_by(column, name)

        # Session duration distribution.
        duration_distribution = (
            sessions.withColumn(
                "bucket",
                F.when(F.col("duration_s") < 60, "<1m")
                .when(F.col("duration_s") < 300, "1-5m")
                .when(F.col("duration_s") < 900, "5-15m")
                .otherwise(">=15m"),
            )
            .withColumn(
                "bucket_order",
                F.when(F.col("duration_s") < 60, 1)
                .when(F.col("duration_s") < 300, 2)
                .when(F.col("duration_s") < 900, 3)
                .otherwise(4),
            )
            .groupBy("bucket", "bucket_order")
            .count()
            .orderBy("bucket_order")
            .drop("bucket_order")
        )
        write_csv(duration_distribution, args.analytics / "session_duration_distribution.csv")

        # Conversion by device / user type / referrer.
        conversion_by_device = (
            sessions.groupBy("device")
            .agg(
                F.count("*").alias("sessions"),
                F.sum("has_purchase_success").alias("purchase_sessions"),
            )
            .withColumn(
                "conversion_rate",
                F.col("purchase_sessions") / F.col("sessions"),
            )
            .orderBy(F.col("conversion_rate").desc())
        )
        write_csv(conversion_by_device, args.analytics / "conversion_by_device.csv")

        conversion_by_user_type = (
            sessions.groupBy("user_type")
            .agg(
                F.count("*").alias("sessions"),
                F.sum("has_purchase_success").alias("purchase_sessions"),
            )
            .withColumn(
                "conversion_rate",
                F.col("purchase_sessions") / F.col("sessions"),
            )
            .orderBy(F.col("conversion_rate").desc())
        )
        write_csv(conversion_by_user_type, args.analytics / "conversion_by_user_type.csv")

        # Late events by day.
        late_by_day = (
            clean.groupBy("dt")
            .agg(
                F.count("*").alias("events"),
                F.sum(F.when(F.col("is_late"), 1).otherwise(0)).alias("late_events"),
                F.avg("ingestion_delay_ms").alias("avg_delay_ms"),
            )
            .withColumn("late_rate", F.col("late_events") / F.col("events"))
            .orderBy("dt")
        )
        write_csv(late_by_day, args.analytics / "late_events_by_day.csv")

        # Compact data-quality impact table.
        impact_rows = [
            ("bot_events", int(bot_events)),
            ("bot_sessions", int(bot_sessions)),
            ("bot_event_share", round(bot_events / clean_rows, 4) if clean_rows else 0.0),
            ("failed_events", int(failed_events)),
            ("failed_event_share", round(failed_events / clean_rows, 4) if clean_rows else 0.0),
            ("failed_purchase_gmv_vnd", safe_float(failed_gmv)),
            ("late_events", int(late_events)),
            ("late_event_share", round(late_events / clean_rows, 4) if clean_rows else 0.0),
            ("avg_ingestion_delay_ms", safe_float(avg_delay)),
        ]
        impact = spark.createDataFrame(
            [(key, str(value)) for key, value in impact_rows],
            schema=StructType(
                [
                    StructField("metric", StringType(), False),
                    StructField("value", StringType(), False),
                ]
            ),
        )
        write_csv(impact, args.analytics / "quality_impact.csv")

        print(json.dumps(summary, ensure_ascii=False, indent=2))
        print(f"Wrote KPI outputs to {args.analytics}")
    finally:
        stop_spark(spark)


if __name__ == "__main__":
    main()
