"""Generate a realistic synthetic e-commerce event dataset.

The generator simulates *sessions* (not independent random events), so the
resulting data can be used for funnel / cart-abandonment / revenue analysis.

Output is either a directory of Parquet part files (recommended for large
runs) or newline-delimited JSON.

Example:
    python src/generate_events.py --events 1000000 --format parquet \
        --out data/raw/events_raw --sample-out data/sample/sample_events.json
"""
from __future__ import annotations

import argparse
import json
import math
import random
import shutil
import time
from collections import Counter, defaultdict, deque
from dataclasses import dataclass
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import Deque, Dict, Iterable, List, Optional, Sequence, Tuple

# ---------------------------------------------------------------------------
# Domain configuration
# ---------------------------------------------------------------------------

CATEGORY_CONFIG = {
    "electronics": {"weight": 0.30, "price_mu": 14.5},
    "fashion": {"weight": 0.25, "price_mu": 13.2},
    "home": {"weight": 0.15, "price_mu": 13.8},
    "beauty": {"weight": 0.15, "price_mu": 12.5},
    "sports": {"weight": 0.10, "price_mu": 13.5},
    "books": {"weight": 0.05, "price_mu": 12.0},
}
CATEGORIES = list(CATEGORY_CONFIG)
CATEGORY_WEIGHTS = [CATEGORY_CONFIG[c]["weight"] for c in CATEGORIES]

CITIES = ["HCM", "HN", "DN", "Hue", "CT", "HP", "BD", "Other"]
CITY_WEIGHTS = [0.32, 0.28, 0.10, 0.06, 0.06, 0.06, 0.06, 0.06]

DEVICES = ["mobile", "web", "tablet"]
DEVICE_WEIGHTS = [0.70, 0.25, 0.05]

REFERRERS = ["google", "facebook", "tiktok", "direct", "email", "ads"]
REFERRER_WEIGHTS = [0.35, 0.25, 0.15, 0.15, 0.05, 0.05]

PAYMENT_METHODS = ["cod", "card", "ewallet", "bank_transfer"]
PAYMENT_WEIGHTS = [0.45, 0.25, 0.25, 0.05]

# Traffic pattern by hour of day (local time).
HOUR_WEIGHTS = [
    1, 1, 1, 1, 1, 2, 3, 5, 7, 8, 8, 9,
    10, 9, 8, 8, 9, 10, 12, 14, 15, 13, 10, 6,
]

EVENT_TYPES = [
    "search",
    "view_product",
    "add_to_cart",
    "remove_from_cart",
    "checkout",
    "purchase",
]

# Reasons used to inject bad records.  Spark must detect these from data,
# the ``_dirty_reason`` column is only kept for auditing the generator.
DIRTY_REASONS = [
    ("null_user", 0.18),
    ("negative_price", 0.15),
    ("zero_quantity", 0.12),
    ("bad_event_type", 0.12),
    ("future_time", 0.15),
    ("missing_product", 0.14),
    ("negative_net_amount", 0.14),
]
DIRTY_NAMES = [r for r, _ in DIRTY_REASONS]
DIRTY_WEIGHTS = [w for _, w in DIRTY_REASONS]

PARQUET_SCHEMA = None  # imported lazily so JSON-only runs do not need pyarrow


# ---------------------------------------------------------------------------
# Helpers
# ---------------------------------------------------------------------------


def weighted_pick(rng: random.Random, values: Sequence[str], weights: Sequence[float]) -> str:
    return rng.choices(values, weights=weights, k=1)[0]


def iso_utc(ms: int) -> str:
    return datetime.fromtimestamp(ms / 1000, tz=timezone.utc).strftime("%Y-%m-%dT%H:%M:%S.%f")[:-3] + "Z"


def build_parquet_schema():
    import pyarrow as pa

    return pa.schema(
        [
            ("event_id", pa.string()),
            ("event_time_ms", pa.int64()),
            ("ingestion_time_ms", pa.int64()),
            ("event_type", pa.string()),
            ("user_id", pa.string()),
            ("session_id", pa.string()),
            ("session_seq", pa.int32()),
            ("user_type", pa.string()),
            ("device", pa.string()),
            ("city", pa.string()),
            ("product_id", pa.string()),
            ("category", pa.string()),
            ("price", pa.int64()),
            ("quantity", pa.int32()),
            ("discount", pa.int64()),
            ("status", pa.string()),
            ("is_bot", pa.bool_()),
            ("order_id", pa.string()),
            ("payment_method", pa.string()),
            ("referrer", pa.string()),
            ("_dirty_reason", pa.string()),
        ]
    )


# ---------------------------------------------------------------------------
# Catalog and users
# ---------------------------------------------------------------------------


@dataclass(frozen=True)
class Product:
    product_id: str
    category: str
    price: int
    weight: float


@dataclass(frozen=True)
class User:
    user_id: str
    city: str
    device: str
    preferred_category: str
    user_type: str
    is_bot: bool
    activity_weight: float


def build_products(count: int, rng: random.Random) -> Tuple[List[Product], Dict[str, List[Product]], Dict[str, List[float]]]:
    per_category = max(1, count // len(CATEGORIES))
    products: List[Product] = []
    by_category: Dict[str, List[Product]] = defaultdict(list)
    product_counter = 0

    for category, cfg in CATEGORY_CONFIG.items():
        category_products: List[Product] = []
        for _ in range(per_category):
            product_counter += 1
            # log-normal price, rounded to 1,000 VND
            price = int(round(math.exp(rng.normalvariate(cfg["price_mu"], 0.45)) / 1000.0) * 1000)
            price = max(50_000, min(price, 50_000_000))
            category_products.append(
                Product(
                    product_id=f"p_{product_counter:05d}",
                    category=category,
                    price=price,
                    weight=0.0,
                )
            )

        # Assign heavy-tailed popularity: a few best-sellers, many long-tail items.
        rng.shuffle(category_products)
        rebuilt: List[Product] = []
        for rank, product in enumerate(category_products):
            rebuilt.append(
                Product(
                    product_id=product.product_id,
                    category=product.category,
                    price=product.price,
                    weight=1.0 / ((rank + 1) ** 1.1),
                )
            )
        by_category[category] = rebuilt
        products.extend(rebuilt)

    weights_by_category = {
        category: [p.weight for p in items] for category, items in by_category.items()
    }
    return products, by_category, weights_by_category


def build_users(count: int, rng: random.Random) -> List[User]:
    users: List[User] = []
    for i in range(count):
        is_bot = rng.random() < 0.01
        activity = rng.paretovariate(1.6)
        if is_bot:
            # Bots are few but generate a disproportionate amount of traffic.
            activity *= 6.0
        users.append(
            User(
                user_id=f"u_{100000 + i}",
                city=weighted_pick(rng, CITIES, CITY_WEIGHTS),
                device=weighted_pick(rng, DEVICES, DEVICE_WEIGHTS),
                preferred_category=weighted_pick(rng, CATEGORIES, CATEGORY_WEIGHTS),
                user_type="new" if rng.random() < 0.40 else "returning",
                is_bot=is_bot,
                activity_weight=activity,
            )
        )
    return users


# ---------------------------------------------------------------------------
# Generator
# ---------------------------------------------------------------------------


class EventGenerator:
    def __init__(
        self,
        seed: int,
        users: List[User],
        products: List[Product],
        products_by_category: Dict[str, List[Product]],
        product_weights_by_category: Dict[str, List[float]],
        start: datetime,
        days: int,
        dirty_rate: float,
        duplicate_rate: float,
        late_rate: float,
        failed_rate: float,
    ) -> None:
        self.rng = random.Random(seed)
        self.users = users
        self.products = products
        self.products_by_category = products_by_category
        self.product_weights_by_category = product_weights_by_category
        self.user_weights = [u.activity_weight for u in users]
        self.start = start
        self.days = days
        self.dirty_rate = dirty_rate
        self.duplicate_rate = duplicate_rate
        self.late_rate = late_rate
        self.failed_rate = failed_rate

        self.event_counter = 0
        self.order_counter = 0
        self.session_counter: Dict[str, int] = defaultdict(int)
        self.recent_clean: Deque[Dict] = deque(maxlen=2000)

    # -- primitives --------------------------------------------------------
    def next_event_id(self) -> str:
        self.event_counter += 1
        return f"evt-{self.event_counter:012d}"

    def next_order_id(self) -> str:
        self.order_counter += 1
        return f"o_{self.order_counter:010d}"

    def pick_user(self) -> User:
        return self.rng.choices(self.users, weights=self.user_weights, k=1)[0]

    def pick_product(self, preferred_category: str) -> Product:
        if self.rng.random() < 0.65:
            category = preferred_category
        else:
            category = weighted_pick(self.rng, CATEGORIES, CATEGORY_WEIGHTS)
        items = self.products_by_category[category]
        weights = self.product_weights_by_category[category]
        return self.rng.choices(items, weights=weights, k=1)[0]

    def session_start_ms(self) -> int:
        day_offset = self.rng.randrange(self.days)
        hour = self.rng.choices(range(24), weights=HOUR_WEIGHTS, k=1)[0]
        minute = self.rng.randrange(60)
        second = self.rng.randrange(60)
        start = self.start + timedelta(days=day_offset, hours=hour, minutes=minute, seconds=second)
        return int(start.timestamp() * 1000)

    def ingestion_delay_ms(self) -> int:
        if self.rng.random() < self.late_rate:
            return self.rng.randint(5 * 60 * 1000, 6 * 60 * 60 * 1000)
        return self.rng.randint(50, 800)

    # -- record creation ---------------------------------------------------
    def make_record(
        self,
        user: User,
        session_id: str,
        session_seq: int,
        event_time_ms: int,
        event_type: str,
        product: Product,
        quantity: int = 1,
        status: str = "success",
        order_id: Optional[str] = None,
        payment_method: Optional[str] = None,
        discount: int = 0,
    ) -> Dict:
        delay = self.ingestion_delay_ms()
        record = {
            "event_id": self.next_event_id(),
            "event_time_ms": event_time_ms,
            "ingestion_time_ms": event_time_ms + delay,
            "event_type": event_type,
            "user_id": user.user_id,
            "session_id": session_id,
            "session_seq": session_seq,
            "user_type": user.user_type,
            "device": user.device,
            "city": user.city,
            "product_id": product.product_id,
            "category": product.category,
            "price": product.price,
            "quantity": quantity,
            "discount": discount,
            "status": status,
            "is_bot": user.is_bot,
            "order_id": order_id,
            "payment_method": payment_method,
            "referrer": weighted_pick(self.rng, REFERRERS, REFERRER_WEIGHTS),
            "_dirty_reason": None,
        }
        self.apply_dirty(record)
        return record

    def apply_dirty(self, record: Dict) -> None:
        if self.rng.random() >= self.dirty_rate:
            return
        reason = self.rng.choices(DIRTY_NAMES, weights=DIRTY_WEIGHTS, k=1)[0]
        if reason == "null_user":
            record["user_id"] = None
        elif reason == "negative_price":
            record["price"] = -abs(int(record["price"] or 1000))
        elif reason == "zero_quantity":
            record["quantity"] = 0
        elif reason == "bad_event_type":
            record["event_type"] = "unknown_event"
        elif reason == "future_time":
            record["ingestion_time_ms"] = int(record["event_time_ms"]) - 60_000
        elif reason == "missing_product":
            record["product_id"] = None
            record["category"] = None
        elif reason == "negative_net_amount":
            record["discount"] = int(record["price"] or 0) + self.rng.randint(1_000, 50_000)
        record["_dirty_reason"] = reason

    def duplicate_some(self, records: List[Dict]) -> List[Dict]:
        """Append a small number of exact duplicates of previously seen records."""
        if not self.recent_clean or self.duplicate_rate <= 0:
            return records
        out = list(records)
        for record in records:
            if self.rng.random() < self.duplicate_rate:
                original = self.rng.choice(self.recent_clean)
                duplicate = dict(original)
                duplicate["_dirty_reason"] = "duplicate_event_id"
                out.append(duplicate)
        return out

    def generate_session(self, user: User) -> List[Dict]:
        self.session_counter[user.user_id] += 1
        session_seq = self.session_counter[user.user_id]
        session_id = f"s_{user.user_id}_{session_seq:04d}"

        start_ms = self.session_start_ms()
        t = start_ms
        records: List[Dict] = []

        # Purchase intent: returning users are a bit more likely to buy.
        intent = self.rng.random() < (0.28 if user.user_type == "returning" else 0.16)

        # 1) Landing: search or first product view.
        if self.rng.random() < 0.35:
            product = self.pick_product(user.preferred_category)
            records.append(
                self.make_record(user, session_id, session_seq, t, "search", product)
            )
            t += self.rng.randint(3, 20) * 1000

        # 2) Browse products.
        n_views = self.rng.randint(18, 45) if user.is_bot else self.rng.randint(1, 9)
        viewed: List[Product] = []
        for _ in range(n_views):
            product = self.pick_product(user.preferred_category)
            viewed.append(product)
            records.append(
                self.make_record(user, session_id, session_seq, t, "view_product", product)
            )
            t += self.rng.randint(5, 90) * 1000

        # Bots only browse; they do not create carts or orders.
        if user.is_bot or not viewed:
            return self.duplicate_some(records)

        # 3) Add to cart.
        cart: List[Tuple[Product, int]] = []
        add_probability = 0.70 if intent else 0.14
        if self.rng.random() < add_probability:
            max_items = min(len(viewed), 3)
            n_items = self.rng.choices([1, 2, 3], weights=[0.70, 0.25, 0.05], k=1)[0]
            n_items = max(1, min(n_items, max_items))
            for product in self.rng.sample(viewed, n_items):
                quantity = self.rng.choices([1, 2, 3], weights=[0.75, 0.20, 0.05], k=1)[0]
                discount = 0
                if self.rng.random() < 0.30:
                    discount = int(product.price * self.rng.uniform(0.05, 0.30))
                records.append(
                    self.make_record(
                        user,
                        session_id,
                        session_seq,
                        t,
                        "add_to_cart",
                        product,
                        quantity=quantity,
                        discount=discount,
                    )
                )
                cart.append((product, quantity))
                t += self.rng.randint(5, 60) * 1000

        # 4) Occasionally remove an item.
        if cart and self.rng.random() < 0.08:
            product, _ = self.rng.choice(cart)
            records.append(
                self.make_record(user, session_id, session_seq, t, "remove_from_cart", product)
            )
            cart = [(p, q) for p, q in cart if p.product_id != product.product_id]
            t += self.rng.randint(5, 40) * 1000

        if not cart:
            return self.duplicate_some(records)

        # 5) Checkout.
        checkout_probability = 0.78 if intent else 0.28
        if self.rng.random() < checkout_probability:
            checkout_product, checkout_quantity = cart[0]
            checkout_status = "failed" if self.rng.random() < self.failed_rate else "success"
            records.append(
                self.make_record(
                    user,
                    session_id,
                    session_seq,
                    t,
                    "checkout",
                    checkout_product,
                    quantity=checkout_quantity,
                    status=checkout_status,
                    payment_method=weighted_pick(self.rng, PAYMENT_METHODS, PAYMENT_WEIGHTS),
                )
            )
            t += self.rng.randint(10, 120) * 1000

            # 6) Purchase.
            purchase_probability = 0.82 if intent else 0.48
            if checkout_status == "success" and self.rng.random() < purchase_probability:
                order_id = self.next_order_id()
                order_failed = self.rng.random() < self.failed_rate
                payment_method = weighted_pick(self.rng, PAYMENT_METHODS, PAYMENT_WEIGHTS)
                for product, quantity in cart:
                    discount = 0
                    if self.rng.random() < 0.30:
                        discount = int(product.price * self.rng.uniform(0.05, 0.30))
                    records.append(
                        self.make_record(
                            user,
                            session_id,
                            session_seq,
                            t,
                            "purchase",
                            product,
                            quantity=quantity,
                            status="failed" if order_failed else "success",
                            order_id=order_id,
                            payment_method=payment_method,
                            discount=discount,
                        )
                    )
                    t += self.rng.randint(1, 10) * 1000

        return self.duplicate_some(records)

    def generate(self, target_events: int) -> Iterable[Dict]:
        produced = 0
        while produced < target_events:
            user = self.pick_user()
            for record in self.generate_session(user):
                yield record
                produced += 1
                if record["_dirty_reason"] is None:
                    self.recent_clean.append(record)
                if produced >= target_events:
                    return


# ---------------------------------------------------------------------------
# Output writer
# ---------------------------------------------------------------------------


class RecordWriter:
    def __init__(
        self,
        out_dir: Path,
        fmt: str,
        batch_size: int,
        part_rows: int,
    ) -> None:
        self.out_dir = out_dir
        self.fmt = fmt
        self.batch_size = batch_size
        self.part_rows = part_rows
        self.buffer: List[Dict] = []
        self.part_index = -1
        self.part_count = 0
        self.part_rows_written = 0
        self.current_handle = None
        self.current_writer = None
        self.total_rows = 0
        self.out_dir.mkdir(parents=True, exist_ok=True)
        self._open_part()

    def _part_path(self) -> Path:
        suffix = "parquet" if self.fmt == "parquet" else "json"
        return self.out_dir / f"events_raw-{self.part_index:05d}.{suffix}"

    def _open_part(self) -> None:
        self._close_part()
        self.part_index += 1
        self.part_rows_written = 0
        path = self._part_path()
        if self.fmt == "parquet":
            import pyarrow.parquet as pq

            schema = PARQUET_SCHEMA or build_parquet_schema()
            self.current_writer = pq.ParquetWriter(path, schema, compression="snappy")
        else:
            self.current_handle = path.open("w", encoding="utf-8")

    def _close_part(self) -> None:
        if self.current_writer is not None:
            self.current_writer.close()
            self.current_writer = None
        if self.current_handle is not None:
            self.current_handle.close()
            self.current_handle = None

    def write(self, record: Dict) -> None:
        self.buffer.append(record)
        self.total_rows += 1
        if len(self.buffer) >= self.batch_size:
            self.flush()

    def flush(self) -> None:
        if not self.buffer:
            return
        if self.fmt == "parquet":
            import pyarrow as pa

            schema = PARQUET_SCHEMA or build_parquet_schema()
            table = pa.Table.from_pylist(self.buffer, schema=schema)
            self.current_writer.write_table(table)
        else:
            for record in self.buffer:
                self.current_handle.write(json.dumps(record, ensure_ascii=False) + "\n")
        self.part_rows_written += len(self.buffer)
        self.buffer.clear()
        if self.part_rows_written >= self.part_rows:
            self._open_part()

    def close(self) -> None:
        self.flush()
        self._close_part()
        self.part_count = self.part_index + 1


# ---------------------------------------------------------------------------
# CLI
# ---------------------------------------------------------------------------


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--events", type=int, default=1_000_000, help="So event can sinh")
    parser.add_argument("--users", type=int, default=20_000, help="So user")
    parser.add_argument("--products", type=int, default=2_000, help="So san pham")
    parser.add_argument("--days", type=int, default=30, help="So ngay cua cua so du lieu")
    parser.add_argument("--start-date", default="2026-11-01", help="Ngay bat dau (YYYY-MM-DD, UTC)")
    parser.add_argument("--seed", type=int, default=42)
    parser.add_argument("--format", choices=["parquet", "json"], default="parquet")
    parser.add_argument("--out", type=Path, default=Path("data/raw/events_raw"))
    parser.add_argument("--sample-out", type=Path, default=Path("data/sample/sample_events.json"))
    parser.add_argument("--sample-count", type=int, default=100)
    parser.add_argument("--dirty-rate", type=float, default=0.02)
    parser.add_argument("--duplicate-rate", type=float, default=0.005)
    parser.add_argument("--late-rate", type=float, default=0.02)
    parser.add_argument("--failed-rate", type=float, default=0.05)
    parser.add_argument("--batch-size", type=int, default=50_000)
    parser.add_argument("--part-rows", type=int, default=250_000)
    parser.add_argument(
        "--overwrite",
        action="store_true",
        help="Xoa thu muc output neu da ton tai",
    )
    return parser.parse_args()


def write_sample(records: List[Dict], path: Path) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    with path.open("w", encoding="utf-8") as handle:
        for record in records:
            sample = {
                "event_id": record["event_id"],
                "event_time": iso_utc(record["event_time_ms"]),
                "ingestion_time": iso_utc(record["ingestion_time_ms"]),
                "event_type": record["event_type"],
                "user_id": record["user_id"],
                "session_id": record["session_id"],
                "session_seq": record["session_seq"],
                "user_type": record["user_type"],
                "device": record["device"],
                "city": record["city"],
                "product_id": record["product_id"],
                "category": record["category"],
                "price": record["price"],
                "quantity": record["quantity"],
                "discount": record["discount"],
                "status": record["status"],
                "is_bot": record["is_bot"],
                "order_id": record["order_id"],
                "payment_method": record["payment_method"],
                "referrer": record["referrer"],
            }
            handle.write(json.dumps(sample, ensure_ascii=False) + "\n")


def main() -> None:
    global PARQUET_SCHEMA
    args = parse_args()
    start = datetime.strptime(args.start_date, "%Y-%m-%d").replace(tzinfo=timezone.utc)

    if args.out.exists() and any(args.out.iterdir()):
        if not args.overwrite:
            raise SystemExit(
                f"Output directory {args.out} is not empty. "
                "Use --overwrite or choose another --out."
            )
        shutil.rmtree(args.out)

    seed_rng = random.Random(args.seed)
    products, products_by_category, product_weights_by_category = build_products(args.products, seed_rng)
    users = build_users(args.users, seed_rng)

    if args.format == "parquet":
        PARQUET_SCHEMA = build_parquet_schema()

    generator = EventGenerator(
        seed=args.seed,
        users=users,
        products=products,
        products_by_category=products_by_category,
        product_weights_by_category=product_weights_by_category,
        start=start,
        days=args.days,
        dirty_rate=args.dirty_rate,
        duplicate_rate=args.duplicate_rate,
        late_rate=args.late_rate,
        failed_rate=args.failed_rate,
    )

    writer = RecordWriter(
        out_dir=args.out,
        fmt=args.format,
        batch_size=args.batch_size,
        part_rows=args.part_rows,
    )

    event_types: Counter = Counter()
    dirty_reasons: Counter = Counter()
    bot_events = 0
    failed_events = 0
    sample_records: List[Dict] = []
    started = time.time()

    print(
        f"Generating {args.events:,} events | users={args.users:,} products={args.products:,} "
        f"days={args.days} format={args.format} seed={args.seed}"
    )

    try:
        for record in generator.generate(args.events):
            writer.write(record)
            event_types[record["event_type"]] += 1
            if record["_dirty_reason"]:
                dirty_reasons[record["_dirty_reason"]] += 1
            if record["is_bot"]:
                bot_events += 1
            if record["status"] == "failed":
                failed_events += 1
            if len(sample_records) < args.sample_count and record["_dirty_reason"] is None and not record["is_bot"]:
                sample_records.append(record)
    finally:
        writer.close()

    elapsed = time.time() - started
    stats = {
        "events": writer.total_rows,
        "users": len(users),
        "products": len(products),
        "days": args.days,
        "start_date": args.start_date,
        "seed": args.seed,
        "format": args.format,
        "output_dir": str(args.out),
        "parts": writer.part_count,
        "elapsed_s": round(elapsed, 2),
        "events_per_second": round(writer.total_rows / elapsed, 1) if elapsed else 0,
        "event_types": dict(event_types),
        "dirty_injected": dict(dirty_reasons),
        "bot_events": bot_events,
        "failed_events": failed_events,
        "config": {
            "dirty_rate": args.dirty_rate,
            "duplicate_rate": args.duplicate_rate,
            "late_rate": args.late_rate,
            "failed_rate": args.failed_rate,
        },
    }

    stats_path = args.out.parent / "generation_stats.json"
    stats_path.write_text(json.dumps(stats, ensure_ascii=False, indent=2), encoding="utf-8")

    if args.sample_out and sample_records:
        write_sample(sample_records, args.sample_out)

    print(json.dumps(stats, ensure_ascii=False, indent=2))
    print(f"Wrote data to {args.out}")
    print(f"Wrote statistics to {stats_path}")
    if args.sample_out and sample_records:
        print(f"Wrote {len(sample_records)} sample rows to {args.sample_out}")


if __name__ == "__main__":
    main()
