# Kịch bản demo và bằng chứng

## 1. Ba kịch bản tải

| Kịch bản | Lệnh | Tốc độ | Mục đích chứng minh |
|---|---|---|---|
| `normal` | `--scenario normal --duration 30` | 100 evt/s | Luồng chạy ổn định, không mất gói |
| `peak` | `--scenario peak --duration 30` | 200 evt/s | Tăng tải 2 lần, latency vẫn chấp nhận được |
| `flash` | `--scenario flash --duration 20` | 200 → **500** evt/s trong giây thứ 6–13 | Flash sale burst + lập luận mở rộng partition |

## 2. Trình tự chạy (Docker)

```powershell
cd D:\Code\DLL\ecom-ingestion

docker compose up -d --wait kafka

# Sinh dữ liệu mẫu nộp kèm repo
docker compose --profile demo run --rm producer `
  python src/data_generator.py --count 100 --scenario normal `
  --out data/sample/sample_events.json

# Kịch bản normal
docker compose --profile demo run --rm producer `
  python src/producer.py --scenario normal --duration 30
docker compose --profile verify run --rm consumer `
  python src/consumer_verify.py --scenario normal --duration 20

# Kịch bản flash
docker compose --profile demo run --rm producer `
  python src/producer.py --scenario flash --duration 20
docker compose --profile verify run --rm consumer `
  python src/consumer_verify.py --scenario flash --duration 20

# Gom báo cáo số liệu
docker compose --profile demo run --rm producer python src/analyze_results.py
```

Xem nhanh topic bằng lệnh (chụp màn hình làm bằng chứng):

```powershell
docker compose exec kafka /opt/kafka/bin/kafka-console-consumer.sh `
  --bootstrap-server localhost:9092 --topic ecom.events.raw `
  --from-beginning --max-messages 5
```

## 3. Log mong đợi

Producer (trích):

```text
INFO | START scenario=flash base_rate=200 duration=12s topic=ecom.events.raw
INFO | sec=005 target=200 sent_sec=200 acked_total=1000 ack_p95_ms=19.3 loop_ms=20.1
INFO | sec=006 target=500 sent_sec=500 acked_total=1500 ack_p95_ms=46.6 loop_ms=55.5
INFO | DONE {"scenario": "flash", "sent": 4500, "acked": 4500, "achieved_rate": 374.5, "ack_p95_ms": 52.64}
```

Consumer (trích):

```text
INFO | DONE {"scenario":"flash","received":4500,"unique":4500,"duplicates":0,"missing":0,
             "producer_to_broker_avg_ms":0.03,"producer_to_broker_p95_ms":0,
             "replay_e2e_p95_ms":12856.28,
             "event_types":{"view_product":2375,"checkout":394,"add_to_cart":741,"purchase":302,"search":688},
             "statuses":{"success":4472,"failed":28},"bot_events":43}
```

## 4. Bảng số liệu phải điền vào báo cáo

Lấy từ `docs/RESULTS.md` sau khi chạy `analyze_results.py`:

| Kịch bản | Target (evt/s) | Đạt được (evt/s) | Ack p95 (ms) | Nhận được | Thiếu seq | Trùng seq | Producer→Broker p95 (ms) |
|---|---:|---:|---:|---:|---:|---:|---:|
| normal | 100 | … | … | … | 0 | 0 | … |
| peak | 200 | … | … | … | 0 | 0 | … |
| flash | 200→500 | … | … | … | 0 | 0 | … |

> `replay_e2e_*` trong file JSON không đưa vào bảng vì consumer chạy sau producer nên con chứa thời gian chờ. Muốn đo E2E thật, chạy consumer song song với producer.

## 5. Danh sách bằng chứng cần chụp

1. `docker compose ps` — Kafka ở trạng thái **healthy**.
2. Log producer kịch bản `flash` (thấy dòng `target=500`).
3. Log consumer có `"missing": 0, "duplicates": 0`.
4. 5 dòng JSON từ `kafka-console-consumer`.
5. File `data/sample/sample_events.json` (100 dòng).
6. `docs/RESULTS.md` + (nếu cài matplotlib) `docs/throughput.png`.
7. Ảnh chụp trang **http://localhost:8000** (Web UI) với bảng kết quả + danh sách sự kiện.

## 6. Cách lập luận khả năng mở rộng (1,5 điểm)

- Topic có **6 partitions**, key = `user_id` → các user khác nhau phân tán đều.
- Khi tải tăng 100 → 500 evt/s, chỉ cần tăng số consumer trong cùng `group_id`; không đổi code producer.
- Thí nghiệm so sánh ack p95 / Producer→Broker p95 giữa `normal` và `flash`: nếu tăng < 2 lần trong khi tải tăng 2,5 lần → chứng tỏ Kafka đệm tốt.
- Volume 17,3 triệu bản ghi/ngày → bắt buộc cần lưu trữ phân vùng ở nhóm sau (`Ingestion → Storage`).

## 7. Sự cố thường gặp

| Lỗi | Nguyên nhân | Fix |
|---|---|---|
| `NoBrokersAvailable` | Dùng nhầm địa chỉ | Trong container: `kafka:9094`; trên host: `localhost:9092` |
| Consumer nhận 0 bản ghi | Topic chưa có data hoặc lọc sai `scenario` | Chạy producer trước; kiểm tra `--scenario` ở cả 2 lệnh phải giống nhau |
| `docker compose run` lỗi profile | Thiếu `--profile` | Thêm `--profile demo` hoặc `--profile verify` |
| Log ghi đè khi chạy lại | `FileHandler(mode="w")` | Đây là cố ý: mỗi kịch bản một file, chạy lại sẽ ghi mới |
| Chạy lại cùng kịch bản bị báo `duplicates > 0` | `EventGenerator` khởi tạo lại `seq = 1` trong khi topic còn bản ghi cũ | Chạy `docker compose down -v` rồi làm lại từ bước 1, hoặc đổi `--seed` khác |
