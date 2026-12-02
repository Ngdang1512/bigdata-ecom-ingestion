"""Shared schema and constants for the PySpark jobs."""
from __future__ import annotations

from pyspark.sql.types import (
    BooleanType,
    IntegerType,
    LongType,
    StringType,
    StructField,
    StructType,
)

RAW_SCHEMA = StructType(
    [
        StructField("event_id", StringType(), True),
        StructField("event_time_ms", LongType(), True),
        StructField("ingestion_time_ms", LongType(), True),
        StructField("event_type", StringType(), True),
        StructField("user_id", StringType(), True),
        StructField("session_id", StringType(), True),
        StructField("session_seq", IntegerType(), True),
        StructField("user_type", StringType(), True),
        StructField("device", StringType(), True),
        StructField("city", StringType(), True),
        StructField("product_id", StringType(), True),
        StructField("category", StringType(), True),
        StructField("price", LongType(), True),
        StructField("quantity", IntegerType(), True),
        StructField("discount", LongType(), True),
        StructField("status", StringType(), True),
        StructField("is_bot", BooleanType(), True),
        StructField("order_id", StringType(), True),
        StructField("payment_method", StringType(), True),
        StructField("referrer", StringType(), True),
        StructField("_dirty_reason", StringType(), True),
    ]
)

EVENT_TYPES = [
    "search",
    "view_product",
    "add_to_cart",
    "remove_from_cart",
    "checkout",
    "purchase",
]

PRODUCT_EVENT_TYPES = [
    "view_product",
    "add_to_cart",
    "remove_from_cart",
    "checkout",
    "purchase",
]
