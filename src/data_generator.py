"""Synthetic e-commerce event generator for the Big Data assignment."""
from __future__ import annotations

import argparse
import json
import random
import time
from dataclasses import dataclass
from pathlib import Path
from typing import Dict, List

CATEGORIES = {
    "electronics": [("p_1001", 1_290_000), ("p_1002", 899_000), ("p_1003", 2_490_000)],
    "fashion": [("p_2001", 399_000), ("p_2002", 259_000), ("p_2003", 799_000)],
    "home": [("p_3001", 599_000), ("p_3002", 1_490_000), ("p_3003", 329_000)],
    "beauty": [("p_4001", 189_000), ("p_4002", 329_000), ("p_4003", 459_000)],
}

EVENT_WEIGHTS = [
    ("view_product", 0.55),
    ("search", 0.15),
    ("add_to_cart", 0.15),
    ("checkout", 0.08),
    ("purchase", 0.07),
]
EVENT_TYPES = [name for name, _ in EVENT_WEIGHTS]
WEIGHTS = [weight for _, weight in EVENT_WEIGHTS]

CITIES = ["HCM", "HN", "DN", "Hue", "CT"]
DEVICES = ["mobile", "web", "tablet"]


@dataclass
class Session:
    user_id: str
    session_id: str
    city: str
    device: str
    preferred_category: str


class EventGenerator:
    """Tao su kien co seq tang dan de consumer co the phat hien mat goi."""

    def __init__(self, seed: int = 42, session_count: int = 50):
        self.rng = random.Random(seed)
        self.seq = 0
        self.sessions: List[Session] = [
            Session(
                user_id=f"u_{1000 + i}",
                session_id=f"s_{i:04d}_{self.rng.randint(1000, 9999)}",
                city=self.rng.choice(CITIES),
                device=self.rng.choice(DEVICES),
                preferred_category=self.rng.choice(list(CATEGORIES)),
            )
            for i in range(session_count)
        ]

    def next_event(self, scenario: str) -> Dict:
        self.seq += 1
        session = self.rng.choice(self.sessions)
        event_type = self.rng.choices(EVENT_TYPES, weights=WEIGHTS, k=1)[0]

        category = (
            session.preferred_category
            if self.rng.random() < 0.7
            else self.rng.choice(list(CATEGORIES))
        )
        product_id, base_price = self.rng.choice(CATEGORIES[category])
        price = int(round(base_price * self.rng.uniform(0.9, 1.1), -3))
        quantity = self.rng.choices([1, 2, 3], weights=[0.75, 0.20, 0.05], k=1)[0]

        is_bot = self.rng.random() < 0.01
        status = "success"
        if event_type in ("checkout", "purchase") and self.rng.random() < 0.05:
            status = "failed"

        now_ms = int(time.time() * 1000)
        ts = time.strftime("%Y-%m-%dT%H:%M:%S", time.gmtime(now_ms / 1000))
        return {
            "event_id": f"evt-{self.seq:09d}",
            "seq": self.seq,
            "scenario": scenario,
            "event_type": event_type,
            "user_id": session.user_id,
            "session_id": session.session_id,
            "product_id": product_id,
            "category": category,
            "price": price,
            "quantity": quantity,
            "status": status,
            "device": session.device,
            "city": session.city,
            "is_bot": is_bot,
            "producer_ts_ms": now_ms,
            "ts": f"{ts}.{now_ms % 1000:03d}Z",
        }


def write_sample(count: int, scenario: str, out: Path, seed: int) -> None:
    gen = EventGenerator(seed=seed)
    out.parent.mkdir(parents=True, exist_ok=True)
    with out.open("w", encoding="utf-8") as fh:
        for _ in range(count):
            fh.write(json.dumps(gen.next_event(scenario), ensure_ascii=False) + "\n")


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description="Tao du lieu mau, khong can Kafka.")
    parser.add_argument("--count", type=int, default=100)
    parser.add_argument("--scenario", default="normal")
    parser.add_argument("--seed", type=int, default=42)
    parser.add_argument("--out", type=Path, default=Path("data/sample/sample_events.json"))
    args = parser.parse_args()
    write_sample(args.count, args.scenario, args.out, args.seed)
    print(f"Da ghi {args.count} ban ghi vao {args.out}")
