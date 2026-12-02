# Dàn ý báo cáo cuối kỳ (khoảng 30 trang)

> Báo cáo kết quả tự sinh: [`ANALYTICS_RESULTS.md`](ANALYTICS_RESULTS.md).
> Tài liệu này là dàn ý để nhóm viết báo cáo PDF, không thay thế báo cáo kết quả.

## Trang bìa và thông tin nhóm

- Tên đề tài: **Phân tích dữ liệu hành vi thương mại điện tử bằng PySpark — Processing → Analytics**.
- Học phần, lớp, giảng viên.
- Thành viên và phân công thực tế (xem `docs/ASSIGNMENT.md`).

## Tóm tắt (150–250 từ)

Cần nêu đủ: bài toán, phạm vi Processing → Analytics, quy mô dữ liệu, công nghệ
(PySpark, Parquet, Spark SQL), các KPI chính và kết quả nổi bật. Không đưa quá
nhiều số vào phần này; chọn 3–4 con số mạnh nhất từ `ANALYTICS_RESULTS.md`.

Gợi ý:

> Đồ án xây dựng pipeline batch xử lý 1 triệu event thương mại điện tử bằng
> PySpark. Pipeline làm sạch, loại trùng, kiểm tra schema, lưu Parquet và tính
> KPI bằng Spark SQL. Kết quả gồm phễu chuyển đổi, GMV/AOV, tỷ lệ bỏ giỏ, mua lại
> và hiệu quả theo ngành hàng, thiết bị, kênh. Hệ thống chạy trong Docker, có
> test tự động và tái lập bằng một lệnh.

## 1. Giới thiệu

- Bối cảnh thương mại điện tử: dữ liệu clickstream và giao dịch tăng nhanh.
- Vấn đề: dữ liệu thô có trùng, thiếu, sai kiểu, bot, event muộn; không thể
  phân tích trực tiếp.
- Mục tiêu:
  - Xây pipeline xử lý dữ liệu lớn từ raw event đến KPI.
  - Chứng minh pipeline hoạt động trên 1–5 triệu event.
  - Đưa ra insight nghiệp vụ có thể hành động.
- Phạm vi: Processing → Analytics; không làm ingestion real-time, không làm dashboard vận hành.
  UI Streamlit chỉ đọc kết quả batch và là thành phần tùy chọn.
- Câu hỏi kỹ thuật:
  1. Làm sạch và dedup 1 triệu event bằng Spark như thế nào?
  2. Các KPI nào phản ánh đúng hành vi mua hàng?
  3. Chất lượng dữ liệu ảnh hưởng thế nào đến KPI?
  4. Pipeline có thể mở rộng lên 5 triệu event không?

## 2. Cơ sở lý thuyết và công nghệ liên quan

- Đặc trưng Big Data: Volume, Velocity, Variety, Veracity, Value.
- Xử lý batch vs streaming; vì sao chọn batch cho bài toán KPI lịch sử.
- Apache Spark: DataFrame, lazy evaluation, partition, shuffle, cache/persist.
- Parquet: columnar, nén, predicate pushdown, partition.
- Spark SQL: `groupBy`, `countDistinct`, `percentile_approx`, window.
- Docker: tái lập môi trường Python 3.11 + Java 17.

Chỉ trình bày lý thuyết gắn trực tiếp với quyết định thiết kế, tránh lan man.

## 3. Dữ liệu và yêu cầu

- Nguồn: generator theo phiên, mô phỏng hành vi thật.
- Schema 21 trường; bảng trường chính và ví dụ bản ghi.
- Quy mô: 1 triệu event, 20k user, 2k sản phẩm, 30 ngày.
- Phân phối: 6 ngành hàng, 8 thành phố, 3 thiết bị, 6 kênh, 4 phương thức thanh toán.
- Nhiễu: 2% dirty, 0,5% duplicate, 2% late, 5% failed, bot.
- Đặc trưng Big Data và lý do cần Spark.
- Input/output contract: trích `docs/DATA_CONTRACT.md`.
- Dữ liệu mẫu: `data/sample/sample_events.json`.

Bảng gợi ý:

| Đặc trưng | Giá trị / bằng chứng |
|---|---|
| Volume | 1.000.000 event, raw/clean Parquet |
| Velocity | Tốc độ sinh event và thời gian xử lý batch |
| Variety | Nhiều event type và chiều phân tích |
| Veracity | Tỷ lệ lỗi, trùng, bot, late |
| Value | GMV, conversion, abandonment, top sản phẩm |

## 4. Thiết kế hệ thống

- Sơ đồ data-flow (dùng Mermaid trong README hoặc vẽ lại bằng draw.io).
- Thành phần:
  1. Generator.
  2. Raw storage.
  3. Spark cleaning.
  4. Clean/rejected storage.
  5. Spark KPI.
  6. Charts + report.
  7. Streamlit UI (tùy chọn, chỉ đọc KPI/figures/report).
- Giao diện dữ liệu giữa các bước (schema, format, partition).
- Quyết định thiết kế và lập luận:
  - Vì sao Parquet thay vì CSV/JSON.
  - Vì sao dedup trước validate.
  - Vì sao tách rejected dataset.
  - Vì sao KPI loại bot nhưng vẫn thống kê bot.
  - Vì sao partition theo `dt`.
  - Vì sao dùng `local[*]` và cách scale.
- Cấu hình Spark: driver memory, shuffle partitions, AQE.

## 5. Cài đặt và triển khai

- Môi trường: Docker, Python 3.11, OpenJDK 17, PySpark 3.5.1.
- Cấu trúc mã nguồn.
- Luồng chạy: `run_pipeline.sh`.
- Các job:
  - `generate_events.py`.
  - `spark_clean.py`.
  - `spark_kpi.py`.
  - `make_charts.py`, `build_report.py`.
  - `app.py` (Streamlit, tùy chọn, không chạy Spark).
- Xử lý lỗi:
  - Output tồn tại → yêu cầu `--overwrite`.
  - Spark schema cố định.
  - Dòng lỗi không làm chết job mà vào rejected.
  - JSON serialization cho cột ngày.
- Cách chạy: `make build`, `make smoke`, `make full`, `make test`.
- Xem kết quả: `make ui` (tùy chọn, `http://localhost:8501`) hoặc đọc trực tiếp
  `data/analytics/`, `docs/figures/`, `docs/ANALYTICS_RESULTS.md`.

## 6. Thực nghiệm và đánh giá

### 6.1. Kịch bản

| Kịch bản | Mục tiêu | Lệnh |
|---|---|---|
| Unit test | Kiểm tra generator/validation | `make test` |
| Smoke | Chạy end-to-end 20k event | `make smoke` |
| Full | Chạy 1 triệu event | `make full` |
| Quality stress | Tăng dirty rate lên 10% | `--dirty-rate 0.10` |
| Scale | Chạy 5 triệu event | `--events 5000000` |

### 6.2. Chỉ số đo

- Thời gian sinh dữ liệu, event/giây.
- Thời gian Spark clean, Spark KPI.
- Tổng thời gian pipeline.
- Số dòng raw, sau dedup, rejected, clean.
- Kích thước raw/clean Parquet.
- KPI và biểu đồ.

### 6.3. Kết quả

- Chèn bảng từ `docs/ANALYTICS_RESULTS.md`.
- Chèn 6–8 biểu đồ quan trọng:
  1. Phễu.
  2. Chất lượng dữ liệu.
  3. GMV theo ngành hàng.
  4. GMV theo ngày.
  5. Thiết bị.
  6. Bỏ giỏ.
  7. Top sản phẩm.
  8. Event muộn/bot.

### 6.4. Nhận xét

- Điểm rơi lớn nhất trong phễu.
- Ngành hàng/kênh/thiết bị đóng góp chính.
- Mức độ ảnh hưởng của bot, failed, late.
- Quan hệ giữa chất lượng dữ liệu và độ tin cậy KPI.
- Thời gian xử lý có phù hợp với quy mô không.

## 7. Kết quả demo

- Ảnh chụp terminal khi chạy `make full`.
- Ảnh chụp cây thư mục output.
- Ảnh biểu đồ.
- Ảnh chụp UI Streamlit (`make ui`) nếu dùng.
- Trích `kpi_summary.json`.
- Trích file rejected để chứng minh lỗi được bắt.
- Mô tả luồng demo 5–7 phút (xem `docs/DEMO_SCENARIOS.md`).

## 8. Thảo luận

### Điểm mạnh

- Đúng scope Processing → Analytics.
- Dữ liệu đủ lớn, có nhiễu thực tế.
- Tách rõ raw/clean/rejected.
- KPI có định nghĩa rõ, loại bot khỏi doanh thu.
- Có test, Docker, báo cáo tự sinh, tái lập một lệnh.
- Có thể scale bằng tham số và Spark cluster.

### Hạn chế

- Dữ liệu synthetic, chưa phải dữ liệu doanh nghiệp thật.
- Local mode, chưa đo trên cluster nhiều máy.
- Chưa có streaming, dashboard vận hành nhiều người dùng, dự báo.
- UI Streamlit chỉ đọc kết quả batch, chưa có phân quyền/alert.
- Chưa có dữ liệu chi phí marketing để tính ROAS/LTV.

### Bài học kỹ thuật

- Schema cố định giúp tránh lỗi suy luận kiểu.
- Dedup phải có tiêu chí rõ (giữ bản mới nhất).
- Không nên loại bot khỏi dữ liệu sạch; chỉ loại khỏi KPI nghiệp vụ.
- Cần phân biệt event muộn (vẫn hợp lệ) và event sai thời gian (bị loại).
- Caching/persist và số partition ảnh hưởng lớn đến thời gian chạy.

### Hướng cải tiến

- Kafka + Structured Streaming cho KPI real-time.
- Delta Lake/Iceberg cho ACID và time travel.
- Dashboard Superset.
- Dự báo churn/CLV.
- Data quality framework (Great Expectations).

## 9. Kết luận

- Trả lời 4 câu hỏi kỹ thuật ở phần 1.
- Khẳng định mức độ đạt yêu cầu 5.1–5.8.
- Kết quả chính và khả năng tích hợp với giai đoạn trước/sau.

## Tài liệu tham khảo

- Apache Spark documentation.
- PySpark API documentation.
- Parquet documentation.
- Docker documentation.
- Spark: The Definitive Guide (nếu dùng).
- Tài liệu học phần.

## Phụ lục

- Hướng dẫn chạy.
- Schema đầy đủ.
- Danh sách file KPI.
- Bảng phân công.
- Ghi chú sử dụng AI (nếu có).
