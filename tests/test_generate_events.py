from __future__ import annotations

import json
import random
import re
import subprocess
import sys
from collections import Counter
from datetime import datetime, timezone
from pathlib import Path

from generate_events import (
    EventGenerator,
    build_products,
    build_users,
)

ROOT = Path(__file__).resolve().parents[1]


def make_generator(dirty_rate: float = 0.05, duplicate_rate: float = 0.02) -> EventGenerator:
    rng = random.Random(7)
    products, by_category, weights = build_products(60, rng)
    users = build_users(120, rng)
    return EventGenerator(
        seed=7,
        users=users,
        products=products,
        products_by_category=by_category,
        product_weights_by_category=weights,
        start=datetime(2026, 11, 1, tzinfo=timezone.utc),
        days=3,
        dirty_rate=dirty_rate,
        duplicate_rate=duplicate_rate,
        late_rate=0.03,
        failed_rate=0.05,
    )


def test_generator_respects_target_and_produces_sessions() -> None:
    records = list(make_generator().generate(4_000))
    assert len(records) == 4_000
    assert all(r["event_id"] for r in records)
    assert all(r["session_id"].startswith("s_") for r in records)
    assert all(r["event_type"] for r in records)

    event_types = Counter(r["event_type"] for r in records)
    assert event_types["view_product"] > event_types["add_to_cart"]
    assert event_types["search"] > 0


def test_generator_injects_duplicates_and_dirty_rows() -> None:
    records = list(make_generator(dirty_rate=0.10, duplicate_rate=0.05).generate(6_000))
    event_ids = Counter(r["event_id"] for r in records)
    assert any(count > 1 for count in event_ids.values()), "expected duplicate event_ids"

    dirty = Counter(r["_dirty_reason"] for r in records if r["_dirty_reason"])
    assert dirty["duplicate_event_id"] > 0
    assert len([name for name in dirty if name != "duplicate_event_id"]) >= 3


def test_generator_orders_purchase_after_checkout_in_session() -> None:
    records = list(make_generator(dirty_rate=0.0, duplicate_rate=0.0).generate(5_000))
    by_session: dict[str, list[dict]] = {}
    for record in records:
        by_session.setdefault(record["session_id"], []).append(record)

    checked = 0
    for session_records in by_session.values():
        types = [r["event_type"] for r in session_records]
        if "purchase" not in types or "checkout" not in types:
            continue
        checked += 1
        assert types.index("checkout") < types.index("purchase")
        purchase = next(r for r in session_records if r["event_type"] == "purchase")
        assert purchase["order_id"]
        assert purchase["payment_method"]
    assert checked > 0


def test_cli_writes_parquet_stats_and_sample(tmp_path: Path) -> None:
    out = tmp_path / "raw"
    sample = tmp_path / "sample.json"
    result = subprocess.run(
        [
            sys.executable,
            str(ROOT / "src" / "generate_events.py"),
            "--events",
            "2500",
            "--users",
            "150",
            "--products",
            "60",
            "--days",
            "3",
            "--format",
            "parquet",
            "--out",
            str(out),
            "--sample-out",
            str(sample),
            "--sample-count",
            "25",
            "--dirty-rate",
            "0.03",
            "--duplicate-rate",
            "0.01",
        ],
        capture_output=True,
        text=True,
        check=True,
    )
    assert "Wrote data to" in result.stdout
    assert list(out.glob("*.parquet"))
    stats = json.loads((tmp_path / "generation_stats.json").read_text(encoding="utf-8"))
    assert stats["events"] == 2_500
    assert stats["format"] == "parquet"
    sample_lines = sample.read_text(encoding="utf-8").strip().splitlines()
    assert len(sample_lines) == 25
    first = json.loads(sample_lines[0])
    assert re.fullmatch(r"\d{4}-\d{2}-\d{2}T\d{2}:\d{2}:\d{2}\.\d{3}Z", first["event_time"])
    assert re.fullmatch(r"\d{4}-\d{2}-\d{2}T\d{2}:\d{2}:\d{2}\.\d{3}Z", first["ingestion_time"])


def test_cli_refuses_to_overwrite_without_flag(tmp_path: Path) -> None:
    out = tmp_path / "raw"
    out.mkdir()
    (out / "keep.txt").write_text("do not delete", encoding="utf-8")
    result = subprocess.run(
        [
            sys.executable,
            str(ROOT / "src" / "generate_events.py"),
            "--events",
            "100",
            "--out",
            str(out),
            "--format",
            "json",
        ],
        capture_output=True,
        text=True,
    )
    assert result.returncode != 0
    assert (out / "keep.txt").read_text(encoding="utf-8") == "do not delete"
