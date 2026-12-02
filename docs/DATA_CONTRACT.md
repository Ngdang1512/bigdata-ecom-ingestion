# Data contract — Processing → Analytics

## 1. Ranh giới trách nhiệm (Yêu cầu 5.1)

- **Bắt đầu:** file Parquet thô tại `data/raw/events_raw/`, do generator hoặc hệ thống
  ingestion trước đó bàn giao.
- **Kết thúc:** các bảng KPI trong `data/analytics/`, biểu đồ trong `docs/figures/`
  và báo cáo `docs/ANALYTICS_RESULTS.md`.
- **Không phụ trách:** thu thập dữ liệu từ web/app, Kafka, dashboard tương tác.
  Các phần đó thuộc Sources → Ingestion và Presentation.
- **Quan hệ với giai đoạn trước:** chỉ cần bên trước cung cấp đúng schema event thô.
  Nếu thay generator bằng Kafka/CDC/API, `spark_clean.py` không phải sửa logic.
- **Quan hệ với giai đoạn sau:** bên sau có thể đọc `events_clean/` hoặc các file KPI
  để làm dashboard, cảnh báo, hoặc mô hình dự báo.

---

## 2. Input (Yêu cầu 5.3)

| Thuộc tính | Giá trị |
|---|---|
| Nguồn | `src/generate_events.py` — sinh event theo phiên |
| Định dạng | Apache Parquet, nén Snappy; hỗ trợ thêm JSON để kiểm tra |
| Đường dẫn mặc định | `data/raw/events_raw/` |
| Quy mô mặc định | 1.000.000 event, 20.000 user, 2.000 sản phẩm, 30 ngày |
| Có thể mở rộng | 5.000.000 event hoặc hơn bằng `--events` |
| Cách sinh | Chọn user theo mức độ hoạt động, sinh session, thêm nhiễu/trùng/muộn/bot |
| Cửa sổ thời gian | 30 ngày, bắt đầu `2026-11-01` theo UTC (có thể đổi) |
| Tỷ lệ nhiễu mặc định | 2% dirty, 0,5% duplicate, 2% late, 5% failed |
| File thống kê | `data/raw/generation_stats.json` |

### 2.1. Schema event thô

| Trường | Kiểu | Ví dụ | Ý nghĩa |
|---|---|---|---|
| `event_id` | string | `evt-000000000123` | Khóa duy nhất của event, dùng để dedup |
| `event_time_ms` | long | `1793512500000` | Thời điểm event xảy ra (epoch ms, UTC) |
| `ingestion_time_ms` | long | `1793512500145` | Thời điểm hệ thống nhận event (epoch ms) |
| `event_type` | string | `add_to_cart` | `search`, `view_product`, `add_to_cart`, `remove_from_cart`, `checkout`, `purchase` |
| `user_id` | string | `u_100338` | Mã người dùng |
| `session_id` | string | `s_u_100338_0001` | Mã phiên |
| `session_seq` | int | `1` | Số thứ tự phiên của user |
| `user_type` | string | `returning` | `new` hoặc `returning` |
| `device` | string | `mobile` | `mobile`, `web`, `tablet` |
| `city` | string | `HCM` | `HCM`, `HN`, `DN`, `Hue`, `CT`, `HP`, `BD`, `Other` |
| `product_id` | string | `p_00042` | Mã sản phẩm; có thể null ở event search |
| `category` | string | `electronics` | `electronics`, `fashion`, `home`, `beauty`, `sports`, `books` |
| `price` | long | `1290000` | Đơn giá (VND) |
| `quantity` | int | `2` | Số lượng |
| `discount` | long | `129000` | Giảm giá trên một đơn vị (VND) |
| `status` | string | `success` | `success` hoặc `failed` |
| `is_bot` | boolean | `false` | Cờ bot do nguồn gắn |
| `order_id` | string | `o_0000000123` | Mã đơn; bắt buộc với purchase thành công |
| `payment_method` | string | `cod` | `cod`, `card`, `ewallet`, `bank_transfer` |
| `referrer` | string | `google` | `google`, `facebook`, `tiktok`, `direct`, `email`, `ads` |
| `_dirty_reason` | string | `negative_price` | Nhãn kiểm thử của generator; bị loại khỏi dữ liệu sạch |

### 2.2. Ví dụ bản ghi

```json
{
  "event_id": "evt-000000000123",
  "event_time_ms": 1793512500000,
  "ingestion_time_ms": 1793512500145,
  "event_type": "purchase",
  "user_id": "u_100338",
  "session_id": "s_u_100338_0001",
  "session_seq": 1,
  "user_type": "returning",
  "device": "mobile",
  "city": "HCM",
  "product_id": "p_00042",
  "category": "electronics",
  "price": 1290000,
  "quantity": 2,
  "discount": 129000,
  "status": "success",
  "is_bot": false,
  "order_id": "o_0000000123",
  "payment_method": "cod",
  "referrer": "google",
  "_dirty_reason": null
}
```

Mẫu 100 dòng sạch, dễ đọc nằm tại `data/sample/sample_events.json`.

---

## 3. Processing: quy tắc làm sạch

Thứ tự xử lý trong `src/spark_clean.py`:

1. Đọc Parquet theo schema cố định.
2. Sinh cột dẫn xuất: `event_ts`, `ingestion_ts`, `dt`, `event_hour`,
   `ingestion_delay_ms`, `is_late`, `gross_amount`, `net_amount`.
3. **Dedup theo `event_id`**, giữ bản ghi có `ingestion_time_ms` mới nhất.
4. Validate và gắn `rejection_reason`.
5. Ghi dữ liệu sạch và dữ liệu bị loại thành hai dataset riêng.

### 3.1. Cột dẫn xuất

| Cột | Công thức / ý nghĩa |
|---|---|
| `event_ts` | `to_timestamp(event_time_ms / 1000)` |
| `ingestion_ts` | `to_timestamp(ingestion_time_ms / 1000)` |
| `dt` | `date_format(event_ts, 'yyyy-MM-dd')`, dùng để partition |
| `event_hour` | Giờ UTC của `event_ts` |
| `ingestion_delay_ms` | `ingestion_time_ms - event_time_ms` |
| `is_late` | `ingestion_delay_ms > 1 giờ` |
| `gross_amount` | `price * quantity` |
| `net_amount` | `(price - discount) * quantity` |

### 3.2. Quy tắc loại dòng

| `rejection_reason` | Điều kiện |
|---|---|
| `missing_event_id` | `event_id` null hoặc rỗng |
| `null_user` | `user_id` null hoặc rỗng |
| `invalid_event_type` | Không thuộc 6 event type hợp lệ |
| `invalid_price` | Event sản phẩm nhưng `price` null hoặc `<= 0` |
| `invalid_quantity` | Event sản phẩm nhưng `quantity` null hoặc `<= 0` |
| `invalid_time` | Timestamp null/âm hoặc `ingestion_time_ms < event_time_ms` |
| `missing_product` | Event sản phẩm nhưng thiếu `product_id` hoặc `category` |
| `negative_net_amount` | `(price - discount) < 0` |
| `invalid_status` | `status` null hoặc không phải `success`/`failed` |
| `missing_order_id` | Purchase thành công nhưng thiếu `order_id` |

**Event đến muộn** (`is_late = true`) vẫn là dữ liệu sạch và vẫn được tính KPI;
cờ này dùng để giám sát độ trễ, không dùng để loại dòng.

### 3.3. Output Processing

| Đường dẫn | Nội dung |
|---|---|
| `data/processed/events_clean/` | Dữ liệu sạch, Parquet, partition theo `dt` |
| `data/processed/rejected/` | Dòng bị loại, giữ các cột flag và `rejection_reason` |
| `data/analytics/quality_metrics.json` | Tổng dòng, số trùng, số loại, lý do loại, bot/failed/late |
| `data/analytics/quality_metrics.csv` | Phiên bản CSV để đưa vào báo cáo |

---

## 4. Analytics: định nghĩa KPI

Các KPI doanh thu và phễu **loại bot** (`is_bot = true`) khỏi denominator.
Failed event vẫn nằm trong dữ liệu sạch nhưng không được tính là purchase thành công.

| KPI | Công thức |
|---|---|
| Business events | Số event sạch có `is_bot = false` |
| Users | `countDistinct(user_id)` trên business events |
| Sessions | `countDistinct(session_id)` trên business events |
| Purchase sessions | Số phiên có ít nhất một `purchase` + `status = success` |
| Orders | `countDistinct(order_id)` của purchase thành công |
| GMV | `sum(net_amount)` của purchase thành công |
| AOV | `GMV / Orders` |
| GMV/user | `GMV / Users` |
| Conversion rate | `Purchase sessions / Sessions` |
| Cart abandonment | Phiên có `add_to_cart` nhưng không có purchase thành công / phiên có `add_to_cart` |
| Repeat purchase rate | User có `>= 2` đơn / user có ít nhất 1 đơn |
| Avg events/session | `Business events / Sessions` |
| Session duration P50/P95 | `percentile_approx(duration_s, 0.5/0.95)` |
| Bot event share | Event bot / tổng event sạch |
| Failed event share | Event `status = failed` / tổng event sạch |
| Late event share | Event `is_late = true` / tổng event sạch |

### 4.1. Phễu

Phễu tính theo **session**, không theo event:

- Bước 1: phiên có `view_product`.
- Bước 2: phiên có `add_to_cart`.
- Bước 3: phiên có `checkout` (kể cả checkout failed).
- Bước 4: phiên có `purchase` thành công.

Mỗi bước báo cáo số phiên, tỷ lệ so với bước trước và tỷ lệ so với bước đầu.

---

## 5. Output Analytics (Yêu cầu 5.4)

| File | Cột chính |
|---|---|
| `kpi_summary.json` / `.csv` | Toàn bộ KPI tổng quan |
| `funnel.csv` | `step`, `sessions`, `rate_from_previous`, `rate_from_view` |
| `daily_metrics.csv` | `dt`, `events`, `sessions`, `users`, `gmv_vnd`, `orders` |
| `hourly_metrics.csv` | `event_hour`, `events`, `sessions`, `gmv_vnd`, `orders` |
| `revenue_by_category.csv` | `category`, `gmv_vnd`, `units`, `orders`, `gmv_share` |
| `revenue_by_city.csv` | `city`, `gmv_vnd`, `units`, `orders`, `gmv_share` |
| `revenue_by_device.csv` | `device`, `gmv_vnd`, `units`, `orders`, `gmv_share` |
| `revenue_by_user_type.csv` | `user_type`, `gmv_vnd`, `units`, `orders`, `gmv_share` |
| `revenue_by_referrer.csv` | `referrer`, `gmv_vnd`, `units`, `orders`, `gmv_share` |
| `revenue_by_payment_method.csv` | `payment_method`, `gmv_vnd`, `units`, `orders`, `gmv_share` |
| `top_products.csv` | `product_id`, `category`, `gmv_vnd`, `units`, `orders`, `views` |
| `cart_abandonment_by_*.csv` | `cart_sessions`, `abandoned_sessions`, `abandonment_rate` |
| `conversion_by_device.csv`, `conversion_by_user_type.csv` | `sessions`, `purchase_sessions`, `conversion_rate` |
| `session_duration_distribution.csv` | `bucket`, `count` |
| `late_events_by_day.csv` | `dt`, `events`, `late_events`, `avg_delay_ms`, `late_rate` |
| `quality_impact.csv` | Bot, failed, late, GMV failed |

### 5.1. Ví dụ output

`funnel.csv`:

```csv
step,sessions,rate_from_previous,rate_from_view
view_product,182345,1.0,1.0
add_to_cart,31200,0.1711,0.1711
checkout,11200,0.3590,0.0614
purchase_success,7800,0.6964,0.0428
```

`kpi_summary.json` (trích):

```json
{
  "clean_events": 980000,
  "business_events": 720000,
  "sessions": 250000,
  "orders": 7800,
  "gmv_vnd": 123456789000,
  "aov_vnd": 15827800,
  "conversion_rate": 0.0312,
  "cart_abandonment_rate": 0.75
}
```

Số liệu thực tế của lần chạy gần nhất nằm trong `data/analytics/` và
`docs/ANALYTICS_RESULTS.md`.

---

## 6. Cấu hình và khả năng tái lập (Yêu cầu 5.8)

| Tham số | Mặc định | Ý nghĩa |
|---|---|---|
| `--events` | 1.000.000 | Số event cần sinh |
| `--users` | 20.000 | Số user |
| `--products` | 2.000 | Số sản phẩm |
| `--days` | 30 | Số ngày dữ liệu |
| `--seed` | 42 | Seed để tái lập dữ liệu |
| `--dirty-rate` | 0,02 | Tỷ lệ dòng bị làm lỗi |
| `--duplicate-rate` | 0,005 | Tỷ lệ event bị nhân bản |
| `--late-rate` | 0,02 | Tỷ lệ event đến muộn 5 phút–6 giờ |
| `--failed-rate` | 0,05 | Tỷ lệ checkout/purchase failed |
| `SPARK_DRIVER_MEMORY` | `3g` | Bộ nhớ driver Spark |
| `SPARK_SHUFFLE_PARTITIONS` | `16` | Số partition shuffle |

Với cùng seed và tham số, dữ liệu sinh ra có cùng phân phối và cùng chuỗi event.
Spark KPI là deterministic trên cùng input.
