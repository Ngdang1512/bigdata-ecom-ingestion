# Phân tích dữ liệu lớn cho thương mại điện tử

**Pipeline batch: Processing → Analytics bằng PySpark**

Đồ án tập trung vào giai đoạn **Processing → Analytics** của quy trình xử lý dữ liệu lớn:
làm sạch dữ liệu hành vi thương mại điện tử ở quy mô lớn, lưu trữ dạng Parquet,
tính KPI bằng Spark SQL và trình bày kết quả dưới dạng bảng, biểu đồ, báo cáo.

> Hệ thống **không** dùng Kafka trong critical path và **không** làm dashboard.
> Phần Sources → Ingestion cũ được giữ nguyên trên branch `legacy-ingestion`.
> Lý do chọn scope này: phù hợp trọng tâm xử lý dữ liệu lớn, có thể chứng minh
> bằng thời gian xử lý, số dòng trước/sau làm sạch và KPI có ý nghĩa nghiệp vụ.

---

## 1. Kiến trúc

```mermaid
flowchart LR
    A[Python event generator] -->|Parquet thô| B[(data/raw/events_raw)]
    B --> C[PySpark: dedup + validate + chuẩn hóa]
    C -->|Parquet sạch, partition theo dt| D[(data/processed/events_clean)]
    C -->|Dòng lỗi + lý do| E[(data/processed/rejected)]
    D --> F[Spark SQL: funnel, GMV, AOV, conversion, abandonment]
    F --> G[CSV/JSON KPI]
    G --> H[matplotlib]
    H --> I[docs/figures/*.png]
    G --> J[Markdown report builder]
    I --> J
    J --> K[docs/ANALYTICS_RESULTS.md]
```

| Tầng | Thành phần | Vai trò |
|---|---|---|
| Source | `src/generate_events.py` | Sinh event theo phiên, có bot, dòng lỗi, dòng trùng, event đến muộn |
| Storage | Parquet + Snappy | Lưu raw và clean; clean partition theo ngày `dt` |
| Processing | PySpark 3.5.1 | Dedup, validate, tính timestamp/amount, tách rejected |
| Analytics | Spark SQL | Tính phễu, GMV, AOV, conversion, bỏ giỏ, mua lại, KPI theo chiều |
| Presentation | matplotlib + Markdown | Biểu đồ PNG và báo cáo tự sinh, không chỉnh tay số liệu |

Chi tiết schema và quy tắc dữ liệu: [`docs/DATA_CONTRACT.md`](docs/DATA_CONTRACT.md).

---

## 2. Vì sao bài toán cần Big Data?

Cấu hình mặc định sinh **1.000.000 event**, 20.000 người dùng, 2.000 sản phẩm
trong 30 ngày. Có thể tăng lên 5 triệu event chỉ bằng một tham số.

| Đặc trưng | Bằng chứng |
|---|---|
| **Volume** | 1–5 triệu event; raw Parquet ~30 MB và clean Parquet ~64 MB ở mức 1 triệu event, tăng theo số event |
| **Velocity** | Generator đạt ~7.215 event/giây ở lần đo 1 triệu event; pipeline xử lý theo batch song song |
| **Variety** | Nhiều loại event, nhiều chiều: người dùng, phiên, sản phẩm, thiết bị, thành phố, kênh, thanh toán |
| **Veracity** | 2% dòng lỗi, 0,5% trùng, 2% event muộn, bot, failed payment |
| **Value** | KPI phục vụ quyết định: GMV, AOV, conversion, bỏ giỏ, mua lại, hiệu quả kênh |

Điểm quan trọng: dữ liệu được xử lý bằng **Spark**, không phải đọc một file nhỏ
bằng pandas. Các phép `groupBy`, `join`, `countDistinct`, `percentile_approx`
được thực hiện phân tán trên DataFrame.

### Kết quả đo trên 1.000.000 event

| Chỉ số | Kết quả |
|---|---|
| Dòng thô → dòng sạch | 1.000.000 → **975.370** (97,54%) |
| Dòng trùng bị loại | 4.950 (0,50%) |
| Dòng không hợp lệ | 19.680 (1,97% trên raw) |
| Đơn hàng thành công | 12.702 |
| GMV | **24.555.906.745 ₫** |
| AOV | 1.933.232 ₫ |
| Tỷ lệ chuyển đổi theo phiên | 9,94% |
| Tỷ lệ bỏ giỏ | 63,4% |
| Tỷ lệ mua lại | 31,34% |
| Tỷ trọng event bot | 22,76% |
| Tỷ lệ event đến muộn | 1,68% |

Thời gian từng stage, kích thước dữ liệu và bảng KPI đầy đủ nằm trong
[`docs/RESULTS.md`](docs/RESULTS.md). Báo cáo tự sinh:
[`docs/ANALYTICS_RESULTS.md`](docs/ANALYTICS_RESULTS.md).

---

## 3. Chạy nhanh

### Yêu cầu

- Docker Desktop, cấp tối thiểu **8 GB RAM** cho Docker.
- Không cần cài Java/PySpark trên máy host: image dùng Python 3.11 + OpenJDK 17.

### Lệnh

```bash
# 1) Build image
make build

# 2) Smoke test 20.000 event, khoảng 1–2 phút
make smoke

# 3) Chạy đầy đủ 1.000.000 event
make full
```

Hoặc chạy trực tiếp:

```bash
docker compose build pipeline
docker compose run --rm pipeline ./src/run_pipeline.sh --events 1000000
```

Các tham số hữu ích:

```bash
# Chạy 5 triệu event
docker compose run --rm pipeline ./src/run_pipeline.sh --events 5000000

# Đổi cấu hình nhiễu dữ liệu
docker compose run --rm pipeline ./src/run_pipeline.sh \
  --events 1000000 --dirty-rate 0.03 --duplicate-rate 0.01 --late-rate 0.03

# Chỉ dựng lại biểu đồ/báo cáo từ KPI đã có
docker compose run --rm pipeline ./src/run_pipeline.sh \
  --skip-generate --skip-clean --skip-kpi
```

---

## 4. KPI được tính

| Nhóm | KPI |
|---|---|
| Tổng quan | Event sạch, event nghiệp vụ (không bot), người dùng, phiên, đơn, GMV, AOV, GMV/người dùng |
| Phễu | Số phiên theo `view → add_to_cart → checkout → purchase`, tỷ lệ từng bước |
| Chuyển đổi | Conversion theo phiên, theo thiết bị, theo loại người dùng |
| Giỏ hàng | Tỷ lệ bỏ giỏ tổng thể và theo thiết bị/thành phố/loại người dùng |
| Doanh thu | GMV theo ngành hàng, thành phố, thiết bị, kênh truy cập, phương thức thanh toán; top sản phẩm |
| Hành vi | Độ dài phiên P50/P95, phân bố độ dài phiên, event/phiên |
| Chất lượng | Tỷ lệ loại, lý do loại, bot, failed event, event đến muộn |
| Thời gian | Lưu lượng và GMV theo ngày, theo giờ; tỷ lệ event muộn theo ngày |

Định nghĩa chi tiết nằm trong [`docs/DATA_CONTRACT.md`](docs/DATA_CONTRACT.md).

---

## 5. Kết quả đầu ra

| Đường dẫn | Nội dung |
|---|---|
| `data/raw/events_raw/` | Event thô dạng Parquet |
| `data/raw/generation_stats.json` | Số event, phân bố event type, số dòng nhiễu đã inject |
| `data/processed/events_clean/` | Dữ liệu sạch, partition theo `dt` |
| `data/processed/rejected/` | Dòng bị loại kèm `rejection_reason` |
| `data/analytics/quality_metrics.json` | Thống kê chất lượng dữ liệu |
| `data/analytics/kpi_summary.json` | KPI tổng quan |
| `data/analytics/*.csv` | Funnel, doanh thu theo chiều, top sản phẩm, bỏ giỏ, độ dài phiên... |
| `docs/figures/*.png` | 14 biểu đồ dùng trong báo cáo |
| `docs/ANALYTICS_RESULTS.md` | Báo cáo kết quả tự sinh từ số liệu |

Báo cáo kết quả đầy đủ: [`docs/ANALYTICS_RESULTS.md`](docs/ANALYTICS_RESULTS.md).

---

## 6. Kiểm thử

```bash
make test
# hoặc
docker compose run --rm pipeline pytest -q
```

Test bao gồm:

- Generator trả đúng số event, có session, có purchase sau checkout.
- Generator inject được dòng trùng và nhiều loại dòng lỗi.
- CLI ghi Parquet, file thống kê và sample đúng.
- Không cho ghi đè output nếu thiếu `--overwrite`.
- Spark validation chấp nhận purchase hợp lệ, loại null user, net amount âm,
  thiếu order id, status null; event muộn bị gắn cờ nhưng không bị loại.

---

## 7. Cấu trúc repo

```text
.
├── Dockerfile                  # Python 3.11 + OpenJDK 17 + PySpark
├── docker-compose.yml          # service pipeline
├── Makefile                    # build / test / smoke / full
├── requirements.txt
├── src/
│   ├── generate_events.py      # sinh dữ liệu theo phiên
│   ├── schemas.py              # schema Spark
│   ├── spark_common.py         # SparkSession local
│   ├── spark_clean.py          # Processing
│   ├── spark_kpi.py            # Analytics
│   ├── make_charts.py          # biểu đồ
│   ├── build_report.py         # báo cáo Markdown
│   └── run_pipeline.sh         # orchestration
├── tests/
├── data/
│   ├── raw/
│   ├── processed/
│   ├── analytics/
│   └── sample/
└── docs/
    ├── DATA_CONTRACT.md
    ├── REPORT_OUTLINE.md
    ├── DEMO_SCENARIOS.md
    ├── ASSIGNMENT.md
    ├── RESULTS.md
    ├── ANALYTICS_RESULTS.md
    └── figures/
```

---

## 8. Giới hạn và hướng mở rộng

- Dữ liệu là **synthetic** có kiểm soát phân phối; dùng để chứng minh pipeline,
  không đại diện cho một doanh nghiệp thật.
- Chạy local mode trên một máy. Có thể chuyển sang Spark standalone/YARN/K8s
  mà không đổi logic KPI.
- Có thể bổ sung Kafka + Structured Streaming để tính KPI gần thời gian thực.
- Có thể bổ sung Superset/Grafana nếu chuyển scope sang Presentation.
- Các KPI nâng cao như LTV, cohort retention, ROAS cần thêm dữ liệu chi phí
  marketing và lịch sử người dùng dài hạn.

---

## 9. Ghi chú về repo cũ

Hệ thống Sources → Ingestion cũ (Kafka producer/consumer, log ingestion) được
giữ nguyên trên branch `legacy-ingestion`. Branch hiện tại chỉ chứa pipeline
Processing → Analytics mới.
