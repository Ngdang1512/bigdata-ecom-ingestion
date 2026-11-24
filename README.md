# Đồ án Nhập môn Dữ liệu lớn — TMĐT Ingestion

**Phạm vi:** `Sources → Ingestion`. Nhóm mình tạo dữ liệu hành vi/giao dịch thương mại điện tử mô phỏng, đẩy realtime vào Kafka và **tự kiểm chứng** bằng consumer độc lập.

> Không dùng dữ liệu thật của người dùng. Mọi `user_id`, `session_id` đều là dữ liệu synthetic do `src/data_generator.py` sinh ra.

## Dùng đồ án này như thế nào?

Web app thường chỉ cần mở trình duyệt. Đồ án này là **pipeline streaming**, nên trình tự là: khởi động Kafka → chạy producer để đẩy sự kiện → chạy consumer để kiểm chứng → mở trang web để xem kết quả.

Repo private: `https://github.com/Ngdang1512/bigdata-ecom-ingestion`

```powershell
git clone https://github.com/Ngdang1512/bigdata-ecom-ingestion.git
cd bigdata-ecom-ingestion

# 1. Khởi động Kafka
docker compose up -d --wait kafka

# 2. Sinh dữ liệu và đẩy vào topic ecom.events.raw (kịch bản flash sale)
docker compose --profile demo run --rm producer `
  python src/producer.py --scenario flash --duration 12

# 3. Consumer đọc lại từ đầu, đếm thiếu/trùng, lưu sự kiện cho web UI
docker compose --profile verify run --rm consumer `
  python src/consumer_verify.py --scenario flash --duration 12

# 4. Gom số liệu thành docs/RESULTS.md
docker compose --profile demo run --rm producer python src/analyze_results.py

# 5. Mở trang demo
docker compose --profile web up -d web
```

Sau bước 5, mở trình duyệt tại **http://localhost:8000**. Trang web hiện KPI, bảng 3 kịch bản, danh sách sự kiện và log producer; tự làm mới mỗi 5 giây.

## Cấu trúc

```text
ecom-ingestion/
├─ README.md
├─ docker-compose.yml          # Kafka (KRaft) + 2 profile: demo, verify
├─ Dockerfile.python           # image chạy producer/consumer (không cần cài Python locally)
├─ requirements.txt            # kafka-python==2.0.2
├─ src/
│  ├─ data_generator.py        # sinh sự kiện mẫu, có seq để phát hiện mất gói
│  ├─ producer.py              # gửi Kafka, log throughput + ack latency
│  ├─ consumer_verify.py       # đọc từ earliest, đếm thiếu/trùng, đo latency, dump events
│  ├─ analyze_results.py       # gom JSON -> docs/RESULTS.md (+ biểu đồ nếu có matplotlib)
│  └─ web_app.py               # trang demo http://localhost:8000 (Python chuẩn)
├─ data/
│  ├─ results/                 # producer_<scenario>.json, consumer_<scenario>.json
│  └─ sample/                  # sample_events.json
├─ logs/                        # producer_<scenario>.log, consumer_<scenario>.log
└─ docs/
   ├─ DATA_CONTRACT.md
   ├─ DEMO_SCENARIOS.md
   ├─ REPORT_OUTLINE.md
   ├─ RESULTS.md               # tạo tự động sau khi chạy analyze_results.py
   └─ ASSIGNMENT.md
```

## Chạy nhanh (chỉ cần Docker)

Từ thư mục `ecom-ingestion`:

```powershell
# 1. Khởi động Kafka và đợi healthy
docker compose up -d --wait kafka

# 2. Tạo 100 bản ghi mẫu để nộp kèm repo
docker compose --profile demo run --rm producer `
  python src/data_generator.py --count 100 --scenario normal `
  --out data/sample/sample_events.json

# 3. Chạy producer 30 giây (kịch bản thường: 100 evt/s)
docker compose --profile demo run --rm producer `
  python src/producer.py --scenario normal --duration 30

# 4. Consumer kiểm chứng (đọc từ earliest, lọc đúng scenario)
docker compose --profile verify run --rm consumer `
  python src/consumer_verify.py --scenario normal --duration 20

# 5. Gom kết quả thành docs/RESULTS.md
docker compose --profile demo run --rm producer python src/analyze_results.py
```

Lặp lại bước 3–4 với `--scenario peak` và `--scenario flash` để có đủ 3 mức tải. Xem chi tiết trong `docs/DEMO_SCENARIOS.md`.

## Demo bằng trình duyệt (Web UI)

```powershell
docker compose --profile web up -d web
```

Mở **http://localhost:8000**. Trang này tự làm mới mỗi 5 giây và hiển thị:

- 4 thẻ KPI: tổng sự kiện nhận, thiếu/trùng, ack p95 cao nhất, tốc độ cao nhất.
- Bảng 3 kịch bản normal / peak / flash kèm thanh throughput.
- Danh sách sự kiện thật đã consumer đọc được (chọn scenario ở dropdown).
- 40 dòng cuối của log producer theo từng kịch bản.

> Web UI đọc dữ liệu từ `data/results/` và `logs/`. Khi chạy lại kịch bản nào, nhớ chạy lại consumer của kịch bản đó để file `events_<scenario>.jsonl` được cập nhật.

## Chạy bằng Python local (nếu bạn đã cài Python)

```powershell
pip install -r requirements.txt
python src/producer.py --scenario normal --duration 30       # dùng localhost:9092
python src/consumer_verify.py --scenario normal --duration 20
python src/analyze_results.py
```

Kafka vẫn phải chạy: `docker compose up -d --wait kafka`.

## Kết quả đầu ra

- Topic Kafka `ecom.events.raw`, **6 partitions**, key = `user_id`, value = JSON.
- Log: `logs/producer_<scenario>.log`, `logs/consumer_<scenario>.log`.
- Số liệu: `data/results/*.json` → bảng tổng hợp `docs/RESULTS.md`.
- Bằng chứng: cop log/ảnh chụp `kafka-console-consumer` vào báo cáo.

## Xử lý sự cố

| Triệu chứng | Cách xử lý |
|---|---|
| `NoBrokersAvailable` trong container | Dùng `kafka:9094` (đã set trong compose). Trên host dùng `localhost:9092`. |
| `docker compose run` báo profile | Nhớ thêm `--profile demo` hoặc `--profile verify`. |
| Kafka chưa sẵn | `docker compose up -d --wait kafka`, xem health bằng `docker compose ps`. |
| Consumer nhận cả 3 kịch bản lẫn lộn | Consumer đã lọc theo field `scenario`; mỗi lần chạy dùng `group_id` mới nên luôn đọc từ đầu. |
| Muốn xóa sạch topic / chạy lại cả 3 kịch bản | `docker compose down -v` rồi làm lại từ đầu. `seq` bắt đầu từ 1 nên nếu không xóa topic, consumer sẽ báo trùng. |
| Consumer báo `duplicates > 0` | Đã chạy kịch bản đó trước đó, `seq` bị lặp | Xóa topic như trên hoặc đổi `--seed`. |
| Không mở được `http://localhost:8000` | Service web chưa chạy hoặc cổng 8000 bị chiếm | `docker compose --profile web ps web`; đổi port trong `docker-compose.yml` nếu cần. |

## Lưu ý học thuật

Nếu dùng AI để soạn code/báo cáo, ghi ngắn vào Phụ lục: công cụ, mục đích, và phần nhóm đã kiểm tra/chỉnh sửa. Cả 3 thành viên phải giải thích được phần mình làm.
