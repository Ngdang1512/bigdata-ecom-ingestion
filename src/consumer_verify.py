"""Consumer doc lap: kiem chung duoc nhan, mat goi, trung lap va do tre."""
from __future__ import annotations

import argparse
import json
import logging
import os
import time
from collections import Counter, deque
from pathlib import Path
from typing import List, Set

from kafka import KafkaConsumer


def percentile(values: List[float], p: float) -> float:
    if not values:
        return 0.0
    ordered = sorted(values)
    idx = min(len(ordered) - 1, int(round(p * (len(ordered) - 1))))
    return ordered[idx]


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument(
        "--bootstrap-servers",
        default=os.getenv("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092"),
    )
    parser.add_argument("--topic", default="ecom.events.raw")
    parser.add_argument(
        "--scenario", choices=["normal", "peak", "flash"], default="normal"
    )
    parser.add_argument("--duration", type=int, default=20)
    parser.add_argument(
        "--events-limit", type=int, default=200, help="So su kien luu cho web UI"
    )
    parser.add_argument("--log-dir", type=Path, default=Path("logs"))
    parser.add_argument("--result-dir", type=Path, default=Path("data/results"))
    args = parser.parse_args()

    args.log_dir.mkdir(parents=True, exist_ok=True)
    args.result_dir.mkdir(parents=True, exist_ok=True)

    logger = logging.getLogger("consumer")
    logger.setLevel(logging.INFO)
    fmt = logging.Formatter("%(asctime)s | %(levelname)s | %(message)s")
    stream = logging.StreamHandler()
    stream.setFormatter(fmt)
    file_handler = logging.FileHandler(
        args.log_dir / f"consumer_{args.scenario}.log", mode="w", encoding="utf-8"
    )
    file_handler.setFormatter(fmt)
    logger.handlers = [stream, file_handler]

    consumer = KafkaConsumer(
        args.topic,
        bootstrap_servers=args.bootstrap_servers.split(","),
        group_id=f"verify-{args.scenario}-{int(time.time() * 1000)}",
        auto_offset_reset="earliest",
        enable_auto_commit=False,
        value_deserializer=lambda message: json.loads(message.decode("utf-8")),
        consumer_timeout_ms=1000,
    )

    seqs: Set[int] = set()
    latencies: List[float] = []
    broker_latencies: List[float] = []
    events = deque(maxlen=max(args.events_limit, 1))
    types: Counter = Counter()
    statuses: Counter = Counter()
    bot_count = 0
    received = 0

    start = time.time()
    logger.info("START verify scenario=%s topic=%s", args.scenario, args.topic)

    while time.time() - start < args.duration:
        batches = consumer.poll(timeout_ms=1000)
        for _, messages in batches.items():
            for msg in messages:
                event = msg.value
                if event.get("scenario") != args.scenario:
                    continue
                received += 1
                seqs.add(event["seq"])
                # msg.timestamp la thoi diem broker ghi nhan -> do tre producer -> broker
                # (van dung duoc du khi consumer doc lai tu earliest).
                if msg.timestamp and msg.timestamp > 0:
                    broker_latencies.append(msg.timestamp - event["producer_ts_ms"])
                # E2E nay bao gom ca thoi gian cho consumer, nen chi de tham khao.
                latencies.append(time.time() * 1000 - event["producer_ts_ms"])
                events.append(event)
                types[event["event_type"]] += 1
                statuses[event["status"]] += 1
                if event.get("is_bot"):
                    bot_count += 1
    consumer.close()

    if seqs:
        missing_count = max(seqs) - min(seqs) + 1 - len(seqs)
        missing_sample = sorted(set(range(min(seqs), max(seqs) + 1)) - seqs)[:10]
    else:
        missing_count, missing_sample = 0, []

    summary = {
        "scenario": args.scenario,
        "received": received,
        "unique": len(seqs),
        "duplicates": received - len(seqs),
        "missing": missing_count,
        "missing_sample": missing_sample,
        "producer_to_broker_avg_ms": (
            round(sum(broker_latencies) / len(broker_latencies), 2)
            if broker_latencies
            else 0
        ),
        "producer_to_broker_p95_ms": round(percentile(broker_latencies, 0.95), 2),
        "replay_e2e_avg_ms": round(sum(latencies) / len(latencies), 2) if latencies else 0,
        "replay_e2e_p95_ms": round(percentile(latencies, 0.95), 2),
        "replay_e2e_max_ms": round(max(latencies), 2) if latencies else 0,
        "event_types": dict(types),
        "statuses": dict(statuses),
        "bot_events": bot_count,
    }
    out = args.result_dir / f"consumer_{args.scenario}.json"
    out.write_text(json.dumps(summary, ensure_ascii=False, indent=2), encoding="utf-8")

    events_path = args.result_dir / f"events_{args.scenario}.jsonl"
    events_path.write_text(
        "\n".join(json.dumps(event, ensure_ascii=False) for event in events) + "\n",
        encoding="utf-8",
    )
    logger.info("DONE %s", json.dumps(summary, ensure_ascii=False))
    print(json.dumps(summary, ensure_ascii=False))


if __name__ == "__main__":
    main()
