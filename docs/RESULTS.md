# Kết quả thực nghiệm — Processing → Analytics

> Tài liệu này tổng hợp bằng chứng của lần chạy đầy đủ **1.000.000 event**.
> Số liệu được lấy trực tiếp từ `data/analytics/pipeline_run.json`,
> `quality_metrics.json`, `kpi_summary.json` và các file CSV trong `data/analytics/`.
> Báo cáo tự sinh chi tiết: [`ANALYTICS_RESULTS.md`](ANALYTICS_RESULTS.md).

## 1. Môi trường đo

| Thành phần | Cấu hình |
|---|---|
| Máy host | macOS, Intel Core i7-8569U, 16 GB RAM |
| Docker Desktop | 8 CPU, 8 GB RAM cấp cho Docker |
| Image | `python:3.11-slim-bookworm` + OpenJDK 17 |
| PySpark | 3.5.1, chạy `local[*]` |
| Spark driver | 3 GB |
| Shuffle partitions | 16 |
| Seed dữ liệu | 42 |
| Lệnh chạy | `docker compose run --rm pipeline ./src/run_pipeline.sh --events 1000000 --users 20000 --products 2000 --days 30` |

## 2. Thời gian và kích thước dữ liệu

### 2.1. Thời gian từng stage

| Stage | Thời gian | Ghi chú |
|---|---:|---|
| Generate | **139 s** | Sinh 1.000.000 event, đạt 7.214,8 event/giây |
| Spark clean | **91 s** | Dedup, validate, tính cột dẫn xuất, ghi Parquet |
| Spark KPI | **79 s** | Nhiều phép `groupBy`, `countDistinct`, `join` |
| Charts | **7 s** | 14 biểu đồ PNG |
| Report | **1 s** | Sinh Markdown từ KPI |
| **Tổng pipeline** | **317 s** | Khoảng 5 phút 17 giây |

Thông lượng end-to-end xấp xỉ **3.155 event/giây** (1.000.000 event / 317 giây),
đã bao gồm cả sinh dữ liệu, làm sạch, tính KPI và trực quan hóa.

### 2.2. Kích thước output

| Dataset | Kích thước |
|---|---:|
| Raw Parquet | 29,9 MB |
| Clean Parquet | 64,3 MB |
| Rejected Parquet | 1,6 MB |
| KPI CSV/JSON | 12,2 KB |
| Figures (14 PNG) | 913,0 KB |

Clean Parquet lớn hơn raw vì có thêm các cột dẫn xuất (`event_ts`, `dt`,
`event_hour`, `gross_amount`, `net_amount`, `is_late`, ...) và được partition
theo ngày. Dữ liệu sạch được ghi partition theo `dt`, giúp các truy vấn theo
ngày chỉ đọc partition liên quan.

## 3. Chất lượng dữ liệu

### 3.1. Số dòng qua từng bước

| Bước | Số dòng | Tỷ lệ |
|---|---:|---:|
| Dữ liệu thô | 1.000.000 | 100% |
| Dòng trùng bị loại | 4.950 | 0,495% trên raw |
| Sau dedup | 995.050 | 99,505% trên raw |
| Dòng không hợp lệ | 19.680 | 1,978% trên sau dedup |
| **Dữ liệu sạch** | **975.370** | **97,537% trên raw** |

Dedup được thực hiện theo `event_id`, giữ bản ghi có `ingestion_time_ms` mới
nhất. Sau đó mới validate trên tập đã dedup.

### 3.2. Lý do loại dòng

| Lý do | Số dòng |
|---|---:|
| `null_user` | 3.661 |
| `invalid_time` | 3.031 |
| `invalid_price` | 2.891 |
| `missing_product` | 2.741 |
| `negative_net_amount` | 2.678 |
| `invalid_event_type` | 2.386 |
| `invalid_quantity` | 2.292 |
| **Tổng** | **19.680** |

Một dòng có thể vi phạm nhiều điều kiện; `rejection_reason` ghi lý do ưu tiên
đầu tiên theo thứ tự kiểm tra. Vì vậy tổng theo lý do bằng đúng số dòng bị loại,
nhưng các cờ riêng lẻ trong `quality_flags` có thể cộng lại lớn hơn.

### 3.3. Đặc trưng dữ liệu sạch

| Chỉ số | Giá trị |
|---|---:|
| Event sạch | 975.370 |
| Event nghiệp vụ (không bot) | 753.331 |
| Event bot | 222.039 (22,76% event sạch) |
| Event failed | 1.804 (0,18% event sạch) |
| Event đến muộn (> 1 giờ) | 16.400 (1,68% event sạch) |
| Độ trễ ingestion trung bình | 219.205 ms (~3,7 phút) |
| Người dùng phân biệt | 19.454 |
| Phiên phân biệt | 134.865 |
| Đơn hàng phân biệt | 12.702 |
| Khoảng thời gian | 2026-11-01 → 2026-12-01 |

Bot vẫn nằm trong dữ liệu sạch để phục vụ giám sát, nhưng bị loại khỏi
denominator của KPI doanh thu và phễu. Vì vậy số user/phiên trong KPI nghiệp vụ
(19.252 user, 127.762 phiên) nhỏ hơn số phân biệt trên toàn bộ dữ liệu sạch.

## 4. KPI nghiệp vụ

| KPI | Giá trị |
|---|---:|
| Event nghiệp vụ | 753.331 |
| Người dùng | 19.252 |
| Phiên | 127.762 |
| Phiên có mua thành công | 12.702 |
| Đơn hàng thành công | 12.702 |
| **GMV** | **24.555.906.745 ₫** |
| AOV | 1.933.232 ₫ |
| GMV / người dùng | 1.275.499 ₫ |
| Tỷ lệ chuyển đổi theo phiên | **9,94%** |
| Tỷ lệ bỏ giỏ | **63,4%** |
| Tỷ lệ mua lại | **31,34%** |
| Event / phiên | 5,9 |
| Độ dài phiên trung bình | 220,85 s |
| Độ dài phiên P50 | 214 s |
| Độ dài phiên P95 | 465 s |
| GMV từ purchase failed | 1.303.544.500 ₫ |

### 4.1. Phễu chuyển đổi theo phiên

| Bước | Số phiên | Tỷ lệ từ bước trước | Tỷ lệ từ đầu phễu |
|---|---:|---:|---:|
| Xem sản phẩm | 127.578 | 99,86% | 100% |
| Thêm giỏ hàng | 34.180 | 26,79% | 26,79% |
| Checkout | 18.532 | 54,22% | 14,53% |
| Mua thành công | 12.702 | 68,54% | **9,96%** |

Điểm rơi lớn nhất là từ **xem sản phẩm → thêm giỏ hàng**: chỉ 26,79% phiên đi
tiếp. Bước **thêm giỏ → checkout** giữ được 54,22%, và **checkout → mua thành
công** đạt 68,54%.

## 5. Phân tích theo chiều

### 5.1. Ngành hàng

| Ngành hàng | GMV | Tỷ trọng |
|---|---:|---:|
| electronics | 15.681.211.264 ₫ | **63,86%** |
| home | 3.238.050.702 ₫ | 13,19% |
| fashion | 2.687.762.561 ₫ | 10,95% |
| sports | 1.672.832.371 ₫ | 6,81% |
| beauty | 1.098.467.675 ₫ | 4,47% |
| books | 177.582.172 ₫ | 0,72% |

### 5.2. Thành phố và kênh truy cập

| Thành phố | GMV | Tỷ trọng |
|---|---:|---:|
| HCM | 7.930.641.679 ₫ | 32,30% |
| HN | 6.629.096.123 ₫ | 27,00% |
| DN | 2.494.041.701 ₫ | 10,16% |
| Các thành phố còn lại | — | 30,55% |

| Kênh | GMV | Tỷ trọng |
|---|---:|---:|
| google | 8.471.500.712 ₫ | **34,50%** |
| facebook | 6.352.403.795 ₫ | 25,87% |
| tiktok | 3.685.886.882 ₫ | 15,01% |
| direct | 3.581.516.079 ₫ | 14,59% |
| email | 1.260.143.680 ₫ | 5,13% |
| ads | 1.204.455.597 ₫ | 4,90% |

### 5.3. Thiết bị và thanh toán

| Thiết bị | GMV | Tỷ trọng GMV | Tỷ lệ chuyển đổi |
|---|---:|---:|---:|
| mobile | 17.394.153.057 ₫ | **70,83%** | 9,84% |
| web | 5.933.181.653 ₫ | 24,16% | 10,11% |
| tablet | 1.228.572.035 ₫ | 5,00% | **10,66%** |

| Phương thức | GMV | Tỷ trọng |
|---|---:|---:|
| cod | 10.795.942.858 ₫ | 43,96% |
| card | 6.366.810.607 ₫ | 25,93% |
| ewallet | 6.146.973.589 ₫ | 25,03% |
| bank_transfer | 1.246.179.691 ₫ | 5,07% |

### 5.4. Bỏ giỏ và độ dài phiên

| Thiết bị | Phiên có giỏ | Bỏ giỏ | Tỷ lệ |
|---|---:|---:|---:|
| mobile | 24.256 | 15.455 | 63,72% |
| web | 8.213 | 5.156 | 62,78% |
| tablet | 1.711 | 1.060 | 61,95% |

| Nhóm thời lượng | Số phiên | Tỷ trọng |
|---|---:|---:|
| < 1 phút | 20.034 | 15,68% |
| 1–5 phút | 68.566 | 53,67% |
| 5–15 phút | 39.162 | 30,65% |

## 6. Nhận xét

1. **Pipeline xử lý ổn định ở quy mô 1 triệu event.** 97,54% dòng thô trở thành
   dữ liệu sạch; phần còn lại được tách riêng kèm lý do thay vì làm hỏng job.
2. **Bot là vấn đề lớn nhất về chất lượng KPI.** Bot chiếm 22,76% event sạch.
   Nếu không loại bot khỏi denominator, tỷ lệ chuyển đổi và hành vi phiên sẽ bị
   sai lệch đáng kể.
3. **Điểm rơi chính nằm ở đầu phễu.** Chỉ 26,79% phiên xem sản phẩm thêm vào
   giỏ. Đây là nơi nên ưu tiên thử nghiệm gợi ý sản phẩm, giá, và nội dung
   trang chi tiết.
4. **Doanh thu tập trung vào electronics và mobile.** Electronics chiếm 63,86%
   GMV; mobile chiếm 70,83% GMV. Cần quản trị rủi ro tập trung ngành hàng và
   tối ưu trải nghiệm mobile trước.
5. **Thanh toán COD chiếm 43,96% GMV.** Tỷ trọng COD cao tạo rủi ro hoàn/hủy
   đơn; nên đo thêm tỷ lệ giao thành công và chi phí vận hành.
6. **Event muộn và failed event vẫn kiểm soát được.** Event muộn chiếm 1,68%,
   failed event chiếm 0,18%. GMV của purchase failed là 1,30 tỷ ₫, tương đương
   khoảng 5,3% GMV thành công — đủ lớn để cần theo dõi riêng.
7. **Hiệu năng phù hợp cho batch.** Tổng pipeline 317 giây cho 1 triệu event
   trên máy 8 CPU / 8 GB RAM. Khi tăng lên 5 triệu event, có thể tăng driver
   memory và shuffle partitions hoặc chuyển sang Spark cluster mà không đổi
   logic KPI.

## 7. Tái lập

```bash
# Build image
docker compose build pipeline

# Chạy đúng cấu hình đã đo
docker compose run --rm pipeline ./src/run_pipeline.sh \
  --events 1000000 --users 20000 --products 2000 --days 30

# Kiểm tra kết quả
cat data/analytics/pipeline_run.json
cat data/analytics/quality_metrics.json
cat data/analytics/kpi_summary.json
ls docs/figures

# Xem trực quan qua UI tùy chọn
make ui
# mở http://localhost:8501
```

Với `--seed 42`, dữ liệu sinh ra có cùng phân phối và cùng chuỗi event; các KPI
Spark là deterministic trên cùng input.

UI Streamlit chỉ đọc các output trên; không chạy lại Spark và không ảnh hưởng
kết quả batch. Dừng UI bằng `make ui-stop`.

## 8. Bằng chứng lưu kèm

| Bằng chứng | Đường dẫn |
|---|---|
| Thời gian stage và kích thước | `data/analytics/pipeline_run.json` |
| Log lần chạy full | `docs/evidence/pipeline_full.log` |
| Chất lượng dữ liệu | `data/analytics/quality_metrics.json` |
| KPI tổng quan | `data/analytics/kpi_summary.json` |
| Phễu | `data/analytics/funnel.csv` |
| Doanh thu theo chiều | `data/analytics/revenue_by_*.csv` |
| Top sản phẩm | `data/analytics/top_products.csv` |
| Bỏ giỏ, độ dài phiên | `data/analytics/cart_abandonment_by_*.csv`, `session_duration_distribution.csv` |
| Biểu đồ | `docs/figures/*.png` (14 file) |
| Báo cáo tự sinh | `docs/ANALYTICS_RESULTS.md` |
| Dữ liệu mẫu | `data/sample/sample_events.json` |
