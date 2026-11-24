"""Tong hop cac file JSON thanh bang chung cho bao cao: docs/RESULTS.md."""
from __future__ import annotations

import json
from pathlib import Path

RESULTS = Path("data/results")
DOCS = Path("docs")
TARGETS = {"normal": "100", "peak": "200", "flash": "200 -> 500"}


def load(prefix: str, scenario: str) -> dict:
    path = RESULTS / f"{prefix}_{scenario}.json"
    if not path.exists():
        return {}
    return json.loads(path.read_text(encoding="utf-8"))


def main() -> None:
    DOCS.mkdir(parents=True, exist_ok=True)
    lines = [
        "# Ket qua thuc nghiem",
        "",
        "Bang duoc tao tu dong boi `src/analyze_results.py` tu cac file trong `data/results/`.",
        "",
        "| Kich ban | Target (evt/s) | Dat duoc (evt/s) | Ack p95 (ms) | Nhan duoc | Thieu seq | Trung seq | Producer->Broker p95 (ms) |",
        "|---|---:|---:|---:|---:|---:|---:|---:|",
    ]
    rates = []
    for scenario in ["normal", "peak", "flash"]:
        producer = load("producer", scenario)
        consumer = load("consumer", scenario)
        if not producer and not consumer:
            continue
        achieved = producer.get("achieved_rate", "—")
        lines.append(
            f"| {scenario} | {TARGETS[scenario]} | {achieved} | "
            f"{producer.get('ack_p95_ms', '—')} | {consumer.get('received', '—')} | "
            f"{consumer.get('missing', '—')} | {consumer.get('duplicates', '—')} | "
            f"{consumer.get('producer_to_broker_p95_ms', '—')} |"
        )
        if isinstance(achieved, (int, float)):
            rates.append((scenario, achieved))

    lines += [
        "",
        "## Cach doc ket qua",
        "",
        "- **Thieu seq = 0** va **Trung seq = 0** chung to luong vao Kafka day du, khong mat goi.",
        "- **Ack p95** do tu producer (send -> broker ack). **Producer->Broker p95** = `msg.timestamp - producer_ts_ms`, van do duoc khi consumer doc lai tu earliest.",
        "- `replay_e2e_*` trong file JSON con bao gom thoi gian cho consumer bat dau doc, nen chi dung de tham khao; muon do E2E that thi chay consumer song song voi producer.",
        "- Kich ban `flash`: 200 evt/s, burst len 500 evt/s trong 7 giay nen **374.5 evt/s la toc do trung binh** cua ca 12 giay (xem log `sec=006..012 target=500`).",
        "- Neu burst 500 evt/s ma ack p95 chi tang tu ~20 len ~53 ms thi the hien duoc kha nang mo rong (6 partitions).",
        "",
        "Anh chup can dan vao bao cao: log producer, log consumer, `kafka-console-consumer`, va file JSON tren.",
    ]

    out = DOCS / "RESULTS.md"
    out.write_text("\n".join(lines) + "\n", encoding="utf-8")
    print(f"Da ghi {out}")

    try:
        import matplotlib.pyplot as plt
    except ImportError:
        print("Bo qua bieu do: chua cai matplotlib (tuy chon).")
        return

    if not rates:
        return
    names = [name for name, _ in rates]
    values = [value for _, value in rates]
    plt.figure(figsize=(7, 4))
    plt.bar(names, values, color=["#4c78a8", "#f58518", "#e45756"])
    plt.ylabel("evt/s")
    plt.title("Throughput theo kich ban")
    plt.tight_layout()
    plt.savefig(DOCS / "throughput.png", dpi=120)
    plt.close()
    print(f"Da ghi {DOCS / 'throughput.png'}")


if __name__ == "__main__":
    main()
