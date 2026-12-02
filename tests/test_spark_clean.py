from __future__ import annotations

import pytest

from spark_clean import add_derived_columns, add_validation_columns
from spark_common import build_spark, stop_spark
from schemas import RAW_SCHEMA


@pytest.fixture(scope="module")
def spark():
    session = build_spark(
        "ecom-pytest-clean",
        master="local[2]",
        driver_memory="1g",
        shuffle_partitions=2,
    )
    yield session
    stop_spark(session)


def base_row(**overrides):
    row = {
        "event_id": "evt-1",
        "event_time_ms": 1_800_000_000_000,
        "ingestion_time_ms": 1_800_000_001_000,
        "event_type": "purchase",
        "user_id": "u_1",
        "session_id": "s_1",
        "session_seq": 1,
        "user_type": "returning",
        "device": "mobile",
        "city": "HCM",
        "product_id": "p_1",
        "category": "electronics",
        "price": 100_000,
        "quantity": 2,
        "discount": 10_000,
        "status": "success",
        "is_bot": False,
        "order_id": "o_1",
        "payment_method": "cod",
        "referrer": "google",
        "_dirty_reason": None,
    }
    row.update(overrides)
    return row


def test_validation_accepts_valid_purchase(spark) -> None:
    df = add_validation_columns(
        add_derived_columns(spark.createDataFrame([base_row()], schema=RAW_SCHEMA))
    )
    row = df.select("rejection_reason", "net_amount", "gross_amount", "is_late").first()
    assert row["rejection_reason"] is None
    assert row["gross_amount"] == 200_000
    assert row["net_amount"] == 180_000
    assert row["is_late"] is False


def test_validation_rejects_null_user_negative_amount_and_missing_order(spark) -> None:
    rows = [
        base_row(event_id="evt-2", user_id=None),
        base_row(event_id="evt-3", discount=150_000),
        base_row(event_id="evt-4", order_id=None),
        base_row(event_id="evt-5", status=None),
    ]
    df = add_validation_columns(add_derived_columns(spark.createDataFrame(rows, schema=RAW_SCHEMA)))
    reasons = {row["event_id"]: row["rejection_reason"] for row in df.collect()}
    assert reasons["evt-2"] == "null_user"
    assert reasons["evt-3"] == "negative_net_amount"
    assert reasons["evt-4"] == "missing_order_id"
    assert reasons["evt-5"] == "invalid_status"


def test_late_event_is_flagged_but_not_rejected(spark) -> None:
    row = base_row(event_id="evt-late", ingestion_time_ms=1_800_000_000_000 + 7_200_000)
    df = add_validation_columns(add_derived_columns(spark.createDataFrame([row], schema=RAW_SCHEMA)))
    result = df.select("is_late", "rejection_reason").first()
    assert result["is_late"] is True
    assert result["rejection_reason"] is None
