<div align="center">

# 🛒 Big Data — TMĐT Ingestion

**Sự kiện hành vi + giao dịch thương mại điện tử → Kafka → Consumer tự kiểm chứng.**

> Không có web app. Có một pipeline streaming chạy thật bằng Docker, kèm log chứng minh **4500/4500 bản ghi, không thiếu, không trùng**.

![Python](https://img.shields.io/badge/Python-3.11-blue?style=flat-square)
![Kafka](https://img.shields.io/badge/Kafka-3.9.0%20KRaft-231F20?style=flat-square)
![Docker](https://img.shields.io/badge/Docker-Compose-2496ED?style=flat-square)
![Scope](https://img.shields.io/badge/scope-Sources%20%E2%86%92%20Ingestion-F59E0B?style=flat-square)
![Data](https://img.shields.io/badge/data-synthetic-6B7280?style=flat-square)
![Report](https://img.shields.io/badge/report-PDF-7C3AED?style=flat-square)

[Repo private](https://github.com/Ngdang1512/bigdata-ecom-ingestion) · [Kết quả](docs/RESULTS.md) · [Kịch bản demo](docs/DEMO_SCENARIOS.md) · [Dàn ý báo cáo](docs/REPORT_OUTLINE.md)

</div>

---

## ⚡ Nếu bạn chỉ có 60 giây

Không cần cài Python. Chỉ cần Docker Desktop đang chạy.

```powershell
git clone https://github.com/Ngdang1512/bigdata-ecom-ingestion.git
cd bigdata-ecom-ingestion

docker compose up -d --wait kafka
docker compose --profile demo run --rm producer `
  python src/producer.py --scenario flash --duration 12
docker compose --profile verify run --rm consumer `
  python src/consumer_verify.py --scenario flash --duration 12
docker compose --profile demo run --rm producer python src/analyze_results.py
```

Log bạn sẽ thấy dạng như sau:

```text
sec=012 target=500 sent_sec=500 acked_total=4500 ack_p95_ms=52.6
DONE {"scenario":"flash","sent":4500,"acked":4500,"achieved_rate":374.5,"ack_p95_ms":52.64}
DONE {"scenario":"flash","received":4500,"duplicates":0,"missing":0}
```

Xem bảng tổng hợp tại [`docs/RESULTS.md`](docs/RESULTS.md).

---

## 📊 Kết quả nổi bật

| Kịch bản | Target | Thực đạt | Ack p95 | Nhận được | Thiếu `seq` | Trùng `seq` |
|---|---:|---:|---:|---:|---:|---:|
| normal | 100 evt/s | 99.9 evt/s | 42.69 ms | 800 | **0** | **0** |
| peak | 200 evt/s | 199.7 evt/s | 20.56 ms | 1600 | **0** | **0** |
| **flash** | **200 → 500 evt/s** | **374.5 evt/s** | **52.64 ms** | **4500** | **0** | **0** |

> `374.5 evt/s` là tốc độ trung bình của cả 12 giây; burst thật là **500 evt/s** trong 7 giây cuối. Dù tăng 2,5 lần, ack p95 chỉ đi từ ~20 ms lên ~53 ms.

**Big Data trong một dòng:** `Velocity` 100 → 500 evt/s · `Volume` ~17,3 triệu bản ghi/ngày · `Veracity` có `is_bot` và `status=failed`.

---

## 🧠 Hệ thống làm gì?

```mermaid
flowchart LR
    A["data_generator.py<br/>Sự kiện synthetic<br/>có seq tăng dần"] --> B["producer.py<br/>key = user_id<br/>acks=all · retries=3"]
    B --> C[("Kafka 3.9.0 · KRaft<br/>ecom.events.raw<br/>6 partitions")]
    C --> D["consumer_verify.py<br/>earliest + group mới<br/>missing / duplicates / latency"]
    C -.-> E[("Nhóm Storage<br/>ngoài phạm vi")]
    D --> F["logs/ · data/results/"]
    F --> G["docs/RESULTS.md"]

    style C fill:#F59E0B,stroke:#B45309,color:#1F2937
    style D fill:#DBEAFE,stroke:#1D4ED8,color:#1F2937
    style G fill:#DCFCE7,stroke:#15803D,color:#1F2937
```

### Vì sao thiết kế thế này?

- **`key = user_id`** → mọi sự kiện của cùng một user đi vào cùng partition, giữ thứ tự per-user.
- **6 partitions** → có thể tăng số consumer song song khi tải tăng.
- **`acks=all` + `retries=3`** → broker xác nhận đã ghi mới coi là gửi thành công.
- **`seq` tăng dần** → consumer phát hiện thiếu/trùng mà không cần lưu thêm state phức tạp.
- **Consumer đọc từ `earliest`** → kiểm chứng lại toàn bộ luồng đã gửi, kể cả chạy sau producer.

Ranh giới: nhóm chỉ làm `Sources → Ingestion`. Không lưu Data Lake, không dashboard, không phân tích ML — xem [Data contract](docs/DATA_CONTRACT.md).

---

## 📁 Cấu trúc repo

<details>
<summary>Bấm để mở cây thư mục</summary>

```text
ecom-ingestion/
├─ README.md                  # trang bạn đang đọc
├─ docker-compose.yml         # kafka + producer + consumer (2 profile: demo, verify)
├─ Dockerfile.python          # Python 3.11 + kafka-python 2.0.2
├─ requirements.txt
├─ src/
│  ├─ data_generator.py       # sinh clickstream/giao dịch mô phỏng, có seq
│  ├─ producer.py             # gửi Kafka, log throughput + ack p95
│  ├─ consumer_verify.py      # earliest, đếm thiếu/trùng, đo latency
│  └─ analyze_results.py      # gom JSON -> docs/RESULTS.md
├─ data/
│  ├─ results/                # producer_<scenario>.json, consumer_<scenario>.json
│  └─ sample/                 # 100 bản ghi mẫu để nộp kèm
├─ logs/                      # producer_<scenario>.log, consumer_<scenario>.log
└─ docs/
   ├─ DATA_CONTRACT.md        # input/output/schema/5V
   ├─ DEMO_SCENARIOS.md       # 3 kịch bản tải + lệnh chạy
   ├─ RESULTS.md              # bảng số liệu thực nghiệm
   ├─ REPORT_OUTLINE.md       # dàn ý báo cáo PDF 9 mục
   └─ ASSIGNMENT.md           # phân công + khai báo AI
```

</details>

---

## 🔁 Chạy lại từ đầu (để số liệu sạch)

`seq` bắt đầu từ `1` mỗi lần producer chạy, nên nếu topic cũ vẫn còn thì consumer sẽ báo trùng. Xóa volume Kafka trước khi demo lại:

```powershell
docker compose down -v

docker compose up -d --wait kafka
docker compose --profile demo run --rm producer `
  python src/producer.py --scenario normal --duration 8
docker compose --profile demo run --rm producer `
  python src/producer.py --scenario peak --duration 8
docker compose --profile demo run --rm producer `
  python src/producer.py --scenario flash --duration 12

docker compose --profile verify run --rm consumer `
  python src/consumer_verify.py --scenario normal --duration 8
docker compose --profile verify run --rm consumer `
  python src/consumer_verify.py --scenario peak --duration 8
docker compose --profile verify run --rm consumer `
  python src/consumer_verify.py --scenario flash --duration 12

docker compose --profile demo run --rm producer python src/analyze_results.py
```

Xem bản ghi thô trong topic:

```powershell
docker compose exec kafka kafka-console-consumer.sh `
  --bootstrap-server localhost:9092 `
  --topic ecom.events.raw --from-beginning --max-messages 3
```

---

## 🧾 Bằng chứng có sẵn

| Loại | File |
|---|---|
| Log producer flash | [`logs/producer_flash.log`](logs/producer_flash.log) |
| Log consumer flash | [`logs/consumer_flash.log`](logs/consumer_flash.log) |
| Số liệu producer/consumer | [`data/results/`](data/results/) |
| Bảng tổng hợp | [`docs/RESULTS.md`](docs/RESULTS.md) |
| 100 bản ghi mẫu | [`data/sample/sample_events.json`](data/sample/sample_events.json) |

Đoạn log thật (`flash`):

```text
2026-11-24 16:12:55,165 | INFO | DONE {"scenario": "flash", "topic": "ecom.events.raw",
"duration_s": 12.02, "sent": 4500, "acked": 4500,
"achieved_rate": 374.5, "ack_avg_ms": 30.94, "ack_p95_ms": 52.64}
```

Consumer sau khi đọc lại từ đầu:

```text
"received": 4500, "unique": 4500, "duplicates": 0, "missing": 0
```

---

## 🛠️ Xử lý sự cố

<details>
<summary>Bấm để xem bảng troubleshoot</summary>

| Triệu chứng | Nguyên nhân | Cách xử lý |
|---|---|---|
| `NoBrokersAvailable` trong container | Dùng nhầm host | Trong compose đã set `kafka:9094`; trên host dùng `localhost:9092` |
| `docker compose run` báo lỗi profile | Service nằm sau profile | Thêm `--profile demo` hoặc `--profile verify` |
| Kafka chưa sẵn | Healthcheck chưa xong | `docker compose up -d --wait kafka`, kiểm tra `docker compose ps` |
| Consumer lẫn cả 3 kịch bản | Chưa lọc scenario | Code đã lọc theo field `scenario`; mỗi lần chạy dùng `group_id` mới |
| `duplicates > 0` | Chạy lại kịch bản cũ, `seq` lặp | `docker compose down -v` rồi chạy lại, hoặc đổi `--seed` |
| Lỗi `kafka.vendor.six.moves` | Python 3.12 không tương thích `kafka-python` | Dùng image `python:3.11-slim` có sẵn trong `Dockerfile.python` |

</details>

<details>
<summary>Chạy bằng Python local (nếu bạn đã cài Python 3.11)</summary>

```powershell
pip install -r requirements.txt
docker compose up -d --wait kafka

python src/producer.py --scenario normal --duration 30
python src/consumer_verify.py --scenario normal --duration 20
python src/analyze_results.py
```

</details>

---

## 🎓 Ghi chú học thuật

- Đây là đồ án **Nhập môn Dữ liệu lớn**, phạm vi `Sources → Ingestion`.
- Dữ liệu hoàn toàn **synthetic**; không dùng thông tin người dùng thật.
- Báo cáo nộp là **PDF**, không phải Word. Xem [`REPORT_OUTLINE.md`](docs/REPORT_OUTLINE.md).
- Phần phân công và khai báo AI tại [`ASSIGNMENT.md`](docs/ASSIGNMENT.md).
- Giải thích khi thuyết trình: **không có thuật toán ML**; cơ chế chính là phân vùng theo key, ack/retry và kiểm chứng mất gói bằng `seq`.

---

<div align="center">

**Python + Kafka + Docker · made for a 3-member Big Data team**

[⬆ Về đầu](#-big-data--tmdt-ingestion)

</div>
