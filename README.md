# Phân tích dữ liệu lớn cho thương mại điện tử

**Pipeline batch: Processing → Analytics bằng PySpark**

Đồ án tập trung vào giai đoạn **Processing → Analytics** của quy trình xử lý dữ liệu lớn:
làm sạch dữ liệu hành vi thương mại điện tử ở quy mô lớn, lưu trữ dạng Parquet,
tính KPI bằng Spark SQL và trình bày kết quả dưới dạng bảng, biểu đồ, báo cáo.

> Hệ thống batch **không** dùng Kafka trong critical path. Giao diện Streamlit là
> lớp trình bày **tùy chọn**, chỉ đọc kết quả có sẵn và không chạy lại Spark.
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
    G -.-> L[Streamlit UI - tùy chọn, chỉ đọc]
    I -.-> L
```

| Tầng | Thành phần | Vai trò |
|---|---|---|
| Source | `src/generate_events.py` | Sinh event theo phiên, có bot, dòng lỗi, dòng trùng, event đến muộn |
| Storage | Parquet + Snappy | Lưu raw và clean; clean partition theo ngày `dt` |
| Processing | PySpark 3.5.1 | Dedup, validate, tính timestamp/amount, tách rejected |
| Analytics | Spark SQL | Tính phễu, GMV, AOV, conversion, bỏ giỏ, mua lại, KPI theo chiều |
| Presentation | matplotlib + Markdown | Biểu đồ PNG và báo cáo tự sinh, không chỉnh tay số liệu |
| Presentation (tùy chọn) | Streamlit | Xem KPI, bảng và biểu đồ đã sinh; không nằm trong critical path |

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

## 3. Chạy bằng terminal

### 3.1. Chuẩn bị

- Docker Desktop, cấp tối thiểu **8 GB RAM** cho Docker.
- Cổng `8501` còn trống nếu muốn dùng UI tùy chọn.
- Không cần cài Java/PySpark trên máy host: image dùng Python 3.11 + OpenJDK 17.

```bash
git clone <repo-url>
cd bigdata-ecom-ingestion
docker info >/dev/null && echo "Docker OK"
make build
```

`make build` chỉ build image `ecom-analytics-pipeline:local`; chưa sinh dữ liệu.

### 3.2. Smoke test rồi chạy đầy đủ

```bash
# 20.000 event, khoảng 1–2 phút
make smoke

# Kiểm tra output sau smoke test
ls data/analytics
ls docs/figures
cat data/analytics/kpi_summary.json

# Chạy đầy đủ 1.000.000 event, khoảng 5 phút trên máy 8 CPU / 8 GB RAM
make full
```

Lưu log của lần chạy đầy đủ:

```bash
make full 2>&1 | tee docs/evidence/pipeline_full.log
```

> `make smoke` và `make full` **ghi đè** dữ liệu/KPI/biểu đồ hiện có trong
> `data/analytics`, `data/processed` và `docs/figures`.

Hoặc gọi trực tiếp wrapper để truyền tham số:

```bash
# Chạy 5 triệu event
docker compose run --rm pipeline ./src/run_pipeline.sh \
  --events 5000000 --users 50000 --products 5000 --days 30

# Đổi cấu hình nhiễu dữ liệu
docker compose run --rm pipeline ./src/run_pipeline.sh \
  --events 1000000 --dirty-rate 0.03 --duplicate-rate 0.01 --late-rate 0.03

# Chỉ dựng lại biểu đồ/báo cáo từ KPI đã có
make charts
# tương đương:
docker compose run --rm pipeline ./src/run_pipeline.sh \
  --skip-generate --skip-clean --skip-kpi
```

Các tham số chính của `run_pipeline.sh`:

| Tham số | Mặc định | Ý nghĩa |
|---|---:|---|
| `--events` | `1000000` | Số event cần sinh |
| `--users` | `20000` | Số người dùng |
| `--products` | `2000` | Số sản phẩm |
| `--days` | `30` | Số ngày dữ liệu |
| `--seed` | `42` | Seed tái lập |
| `--dirty-rate` | `0.02` | Tỷ lệ dòng lỗi |
| `--duplicate-rate` | `0.005` | Tỷ lệ dòng trùng |
| `--late-rate` | `0.02` | Tỷ lệ event đến muộn |
| `--skip-generate`, `--skip-clean`, `--skip-kpi` | — | Bỏ qua stage tương ứng |
| `--skip-charts`, `--skip-report` | — | Bỏ qua stage tương ứng |

Sau khi chạy, kiểm tra:

```bash
cat data/analytics/pipeline_run.json
cat data/analytics/quality_metrics.json
sed -n '1,80p' docs/ANALYTICS_RESULTS.md
```

### 3.3. Xem kết quả bằng UI (tùy chọn)

UI là một Streamlit app **chỉ đọc** `data/analytics`, `docs/figures` và
`docs/ANALYTICS_RESULTS.md`. UI không chạy Spark, không sửa dữ liệu và không
nằm trong critical path của pipeline.

```bash
# Build image (nếu chưa) và chạy UI nền
make ui

# Mở trình duyệt
open http://localhost:8501        # macOS
# hoặc: xdg-open http://localhost:8501

# Xem log
make ui-logs

# Dừng và xóa container UI
make ui-stop
```

Nếu cổng `8501` bận:

```bash
UI_PORT=8601 make ui
# mở http://localhost:8601
```

Chạy UI trực tiếp trên host (không qua Docker):

```bash
python3 -m venv .venv
source .venv/bin/activate
pip install -r requirements-ui.txt
streamlit run src/app.py
```

UI đọc dữ liệu tại thời điểm mở trang. Sau khi chạy lại `make full`/`make smoke`,
bấm **Làm mới dữ liệu** trong sidebar để xóa cache và đọc kết quả mới.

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
- UI Streamlit render được với dữ liệu KPI hiện có (bỏ qua nếu chưa cài Streamlit).

---

## 7. Cấu trúc repo

```text
.
├── Dockerfile                  # Python 3.11 + OpenJDK 17 + PySpark + Streamlit
├── docker-compose.yml          # service pipeline và ui
├── Makefile                    # build / test / smoke / full / ui
├── requirements.txt            # pipeline
├── requirements-ui.txt         # Streamlit (tùy chọn)
├── src/
│   ├── generate_events.py      # sinh dữ liệu theo phiên
│   ├── schemas.py              # schema Spark
│   ├── spark_common.py         # SparkSession local
│   ├── spark_clean.py          # Processing
│   ├── spark_kpi.py            # Analytics
│   ├── make_charts.py          # biểu đồ
│   ├── build_report.py         # báo cáo Markdown
│   ├── app.py                  # UI Streamlit chỉ đọc kết quả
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
- UI Streamlit chỉ phục vụ xem kết quả batch. Nếu cần dashboard nhiều người dùng,
  phân quyền hoặc alert, có thể thay bằng Superset/Grafana.
- UI không nằm trong critical path: lỗi UI không ảnh hưởng pipeline, và pipeline
  không phụ thuộc Streamlit.
- Các KPI nâng cao như LTV, cohort retention, ROAS cần thêm dữ liệu chi phí
  marketing và lịch sử người dùng dài hạn.

---

## 9. Ghi chú về repo cũ

Hệ thống Sources → Ingestion cũ (Kafka producer/consumer, log ingestion) được
giữ nguyên trên branch `legacy-ingestion`. Branch hiện tại chỉ chứa pipeline
Processing → Analytics mới.
