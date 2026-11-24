"""Kafka producer: gui su kien TMDT realtime va log throughput/ack latency."""
from __future__ import annotations

import argparse
import json
import logging
import os
import time
from pathlib import Path
from typing import List

from kafka import KafkaProducer

from data_generator import EventGenerator

SCENARIOS = {
    "normal": {"base": 100, "burst": None, "burst_start": None, "burst_duration": 0},
    "peak": {"base": 200, "burst": None, "burst_start": None, "burst_duration": 0},
    "flash": {"base": 200, "burst": 500, "burst_start": 5, "burst_duration": 8},
}


def percentile(values: List[float], p: float) -> float:
    if not values:
        return 0.0
    ordered = sorted(values)
    idx = min(len(ordered) - 1, int(round(p * (len(ordered) - 1))))
    return ordered[idx]


def target_rate(scenario: str, elapsed: int) -> int:
    cfg = SCENARIOS[scenario]
    burst = cfg["burst"]
    if burst and cfg["burst_start"] <= elapsed < cfg["burst_start"] + cfg["burst_duration"]:
        return burst
    return cfg["base"]


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument(
        "--bootstrap-servers",
        default=os.getenv("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092"),
    )
    parser.add_argument("--topic", default="ecom.events.raw")
    parser.add_argument("--scenario", choices=list(SCENARIOS), default="normal")
    parser.add_argument("--duration", type=int, default=60, help="So giay chay")
    parser.add_argument("--seed", type=int, default=42)
    parser.add_argument("--log-dir", type=Path, default=Path("logs"))
    parser.add_argument("--result-dir", type=Path, default=Path("data/results"))
    args = parser.parse_args()

    args.log_dir.mkdir(parents=True, exist_ok=True)
    args.result_dir.mkdir(parents=True, exist_ok=True)

    logger = logging.getLogger("producer")
    logger.setLevel(logging.INFO)
    fmt = logging.Formatter("%(asctime)s | %(levelname)s | %(message)s")
    stream = logging.StreamHandler()
    stream.setFormatter(fmt)
    file_handler = logging.FileHandler(
        args.log_dir / f"producer_{args.scenario}.log", mode="w", encoding="utf-8"
    )
    file_handler.setFormatter(fmt)
    logger.handlers = [stream, file_handler]

    ack_latencies: List[float] = []
    acked = 0

    def on_success(msg, sent_at_ms: float) -> None:
        # RecordMetadata khong chua payload, nen dung timestamp luu luc goi send().
        nonlocal acked
        acked += 1
        ack_latencies.append(time.time() * 1000 - sent_at_ms)

    def on_error(err) -> None:
        logger.warning("Delivery failed: %s", err)

    producer = KafkaProducer(
        bootstrap_servers=args.bootstrap_servers.split(","),
        value_serializer=lambda value: json.dumps(value, ensure_ascii=False).encode("utf-8"),
        key_serializer=lambda key: key.encode("utf-8"),
        acks="all",
        retries=3,
        linger_ms=10,
        batch_size=16 * 1024,
    )

    gen = EventGenerator(seed=args.seed)
    start = time.time()
    logger.info(
        "START scenario=%s base_rate=%d duration=%ds topic=%s",
        args.scenario,
        SCENARIOS[args.scenario]["base"],
        args.duration,
        args.topic,
    )

    try:
        for second in range(args.duration):
            loop_start = time.time()
            rate = target_rate(args.scenario, second)
            for _ in range(rate):
                event = gen.next_event(args.scenario)
                sent_at_ms = event["producer_ts_ms"]
                future = producer.send(args.topic, key=event["user_id"], value=event)
                future.add_callback(
                    lambda msg, sent=sent_at_ms: on_success(msg, sent)
                )
                future.add_errback(on_error)
            producer.flush(timeout=5)
            elapsed = time.time() - loop_start
            logger.info(
                "sec=%03d target=%d sent_sec=%d acked_total=%d ack_p95_ms=%.1f loop_ms=%.1f",
                second + 1,
                rate,
                rate,
                acked,
                percentile(ack_latencies, 0.95),
                elapsed * 1000,
            )
            if elapsed < 1:
                time.sleep(1 - elapsed)
    finally:
        producer.flush(timeout=15)
        producer.close(timeout=5)

    total_elapsed = time.time() - start
    summary = {
        "scenario": args.scenario,
        "topic": args.topic,
        "duration_s": round(total_elapsed, 2),
        "sent": gen.seq,
        "acked": acked,
        "achieved_rate": round(gen.seq / total_elapsed, 1),
        "ack_avg_ms": round(sum(ack_latencies) / len(ack_latencies), 2) if ack_latencies else 0,
        "ack_p95_ms": round(percentile(ack_latencies, 0.95), 2),
    }
    summary_path = args.result_dir / f"producer_{args.scenario}.json"
    summary_path.write_text(json.dumps(summary, ensure_ascii=False, indent=2), encoding="utf-8")
    logger.info("DONE %s", json.dumps(summary, ensure_ascii=False))
    print(json.dumps(summary, ensure_ascii=False))


if __name__ == "__main__":
    main()
