# Ket qua thuc nghiem

Bang duoc tao tu dong boi `src/analyze_results.py` tu cac file trong `data/results/`.

| Kich ban | Target (evt/s) | Dat duoc (evt/s) | Ack p95 (ms) | Nhan duoc | Thieu seq | Trung seq | Producer->Broker p95 (ms) |
|---|---:|---:|---:|---:|---:|---:|---:|
| normal | 100 | 99.9 | 42.69 | 800 | 0 | 0 | 0 |
| peak | 200 | 199.7 | 20.56 | 1600 | 0 | 0 | 0 |
| flash | 200 -> 500 | 374.5 | 52.64 | 4500 | 0 | 0 | 0 |

## Cach doc ket qua

- **Thieu seq = 0** va **Trung seq = 0** chung to luong vao Kafka day du, khong mat goi.
- **Ack p95** do tu producer (send -> broker ack). **Producer->Broker p95** = `msg.timestamp - producer_ts_ms`, van do duoc khi consumer doc lai tu earliest.
- `replay_e2e_*` trong file JSON con bao gom thoi gian cho consumer bat dau doc, nen chi dung de tham khao; muon do E2E that thi chay consumer song song voi producer.
- Kich ban `flash`: 200 evt/s, burst len 500 evt/s trong 7 giay nen **374.5 evt/s la toc do trung binh** cua ca 12 giay (xem log `sec=006..012 target=500`).
- Neu burst 500 evt/s ma ack p95 chi tang tu ~20 len ~53 ms thi the hien duoc kha nang mo rong (6 partitions).

Anh chup can dan vao bao cao: log producer, log consumer, `kafka-console-consumer`, va file JSON tren.
