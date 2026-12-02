# Phân tích dữ liệu hành vi thương mại điện tử bằng PySpark

> Báo cáo được sinh tự động từ pipeline batch `generate → clean → KPI → charts`. Toàn bộ số liệu lấy từ `data/analytics/`, không chỉnh tay.

## 1. Tóm tắt điều hành

Pipeline xử lý **753.331 event nghiệp vụ** (**975.370 event sạch**, đã loại bot khỏi KPI doanh thu) trong giai đoạn **2026-11-01 → 2026-12-01**. Dữ liệu đại diện cho **19.252 người dùng**, **127.762 phiên** và **12.702 đơn hàng thành công**.

- **GMV:** 24.555.906.745 ₫; **AOV:** 1.933.232 ₫; **GMV/người dùng:** 1.275.499 ₫.
- **Tỷ lệ chuyển đổi theo phiên:** 9.94%; **tỷ lệ mua lại:** 31.34%; **tỷ lệ bỏ giỏ:** 63.40%.
- **Ngành hàng dẫn đầu:** electronics (63.86% GMV); **thành phố dẫn đầu:** HCM (32.30% GMV); **nguồn truy cập dẫn đầu:** google (34.50% GMV).
- **Thiết bị chuyển đổi tốt nhất:** tablet (10.66%); tỷ trọng GMV mobile 70.83%.
- **Khung giờ doanh thu cao nhất:** 20:00 UTC (2.073.527.908 ₫).
- **Chất lượng dữ liệu:** loại 19.680 dòng lỗi (1.98%) và 4.950 dòng trùng (0.50%).
- **Hiệu năng:** tổng pipeline 317 giây; raw 29.9 MB, clean 64.3 MB. Sinh dữ liệu đạt 7.214.8 event/giây.

## 2. Bài toán và kiến trúc xử lý

Hệ thống chuyển từ mô hình ingestion sang **Processing → Analytics**: dữ liệu event thô được sinh theo phiên với đầy đủ hành vi `search → view_product → add_to_cart → checkout → purchase`, sau đó được PySpark làm sạch, lưu dạng Parquet và tính KPI bằng Spark SQL.

| Tầng | Công nghệ | Vai trò |
|---|---|---|
| Nguồn dữ liệu | Python generator | Sinh event theo phiên, có nhiễu, trùng, event muộn, bot |
| Raw storage | Parquet | Lưu event thô, partition theo file, nén Snappy |
| Processing | PySpark 3.5.1 | Dedup, validate, chuẩn hóa thời gian, tính amount |
| Analytics | Spark SQL + Parquet | Funnel, GMV, AOV, conversion, abandonment, repeat purchase |
| Presentation | matplotlib + Markdown | Biểu đồ PNG và báo cáo có thể tái lập |

**Lý do dùng Spark:** dữ liệu mục tiêu 1–5 triệu event, vượt quá mức phù hợp của pandas trên một máy. Spark xử lý song song, tận dụng partition và có thể mở rộng sang cluster mà không đổi logic KPI.

### 2.1. Hiệu năng lần chạy

| Stage | Thời gian (giây) | Ghi chú |
|---|---|---|
| Generate | 139 | 7.214.8 event/giây |
| Spark clean | 91 | Dedup + validate + ghi Parquet |
| Spark KPI | 79 | Nhiều phép groupBy/join trên dữ liệu sạch |
| Charts | 7 | 14 biểu đồ PNG |
| Report | 1 | Markdown tự sinh |
| Tổng | 317 | Bao gồm toàn bộ pipeline |

| Dataset | Kích thước |
|---|---|
| Raw Parquet | 29.9 MB |
| Clean Parquet | 64.3 MB |
| Rejected Parquet | 1.6 MB |
| KPI CSV/JSON | 12.2 KB |
| Figures | 913.0 KB |

Cấu hình: 1.000.000 event, 20.000 user, 2.000 sản phẩm, 30 ngày, seed `42`, driver `3g`, 16 shuffle partitions.

## 3. Dữ liệu và chất lượng dữ liệu

| Chỉ số | Giá trị |
|---|---|
| Tổng dòng thô | 1.000.000 |
| Dòng trùng bị loại | 4.950 |
| Sau dedup | 995.050 |
| Dòng không hợp lệ | 19.680 |
| Dòng sạch | 975.370 |
| Tỷ lệ loại | 1.98% |
| Tỷ lệ trùng | 0.50% |
| Người dùng phân biệt | 19.454 |
| Phiên phân biệt | 134.865 |
| Đơn hàng phân biệt | 12.702 |
| Độ trễ ingestion trung bình | 219.205.28 ms |

**Lý do loại dòng:**

| Lý do | Số dòng |
|---|---|
| null_user | 3.661 |
| invalid_time | 3.031 |
| invalid_price | 2.891 |
| missing_product | 2.741 |
| negative_net_amount | 2.678 |
| invalid_event_type | 2.386 |
| invalid_quantity | 2.292 |

![Hình 1. Tổng quan làm sạch dữ liệu](figures/11_data_quality.png)

*Hình 1. Tổng quan làm sạch dữ liệu*

Các quy tắc kiểm tra gồm: thiếu `event_id`/`user_id`, sai `event_type`, giá hoặc số lượng không dương, thời gian không hợp lệ, thiếu sản phẩm, net amount âm và trạng thái không hợp lệ. Dedup theo `event_id`, giữ bản ghi có `ingestion_time_ms` mới nhất.

## 4. KPI tổng quan

| KPI | Giá trị |
|---|---|
| Event sạch | 975.370 |
| Event nghiệp vụ (không bot) | 753.331 |
| Người dùng | 19.252 |
| Phiên | 127.762 |
| Phiên có mua thành công | 12.702 |
| Đơn hàng thành công | 12.702 |
| GMV | 24.555.906.745 ₫ |
| AOV | 1.933.232 ₫ |
| GMV / người dùng | 1.275.499 ₫ |
| Tỷ lệ chuyển đổi | 9.94% |
| Tỷ lệ bỏ giỏ | 63.40% |
| Tỷ lệ mua lại | 31.34% |
| Event / phiên | 5.90 |
| Độ dài phiên trung bình | 220.85 giây |
| Độ dài phiên P50 | 214.00 giây |
| Độ dài phiên P95 | 465.00 giây |

## 5. Phễu chuyển đổi

| Bước | Số phiên | Tỷ lệ từ bước trước | Tỷ lệ từ đầu phễu |
|---|---|---|---|
| Xem sản phẩm | 127.578 | 99.86% | 100.00% |
| Thêm giỏ hàng | 34.180 | 26.79% | 26.79% |
| Checkout | 18.532 | 54.22% | 14.53% |
| Mua thành công | 12.702 | 68.54% | 9.96% |

Chỉ **9.96%** số phiên xem sản phẩm đi đến mua thành công. Điểm rơi lớn nhất cần phân tích là bước từ xem sản phẩm sang thêm giỏ hàng (26.79% đi tiếp).

![Hình 2. Phễu chuyển đổi theo phiên](figures/01_funnel.png)

*Hình 2. Phễu chuyển đổi theo phiên*

**Chuyển đổi theo thiết bị:**

| Thiết bị | Phiên | Phiên mua | Tỷ lệ chuyển đổi |
|---|---|---|---|
| tablet | 6.201 | 661 | 10.66% |
| web | 30.697 | 3.103 | 10.11% |
| mobile | 90.864 | 8.938 | 9.84% |

**Chuyển đổi theo loại người dùng:**

| Loại người dùng | Phiên | Phiên mua | Tỷ lệ chuyển đổi |
|---|---|---|---|
| returning | 78.201 | 9.053 | 11.58% |
| new | 49.561 | 3.649 | 7.36% |

![Hình 3. Hiệu quả theo thiết bị](figures/07_device_performance.png)

*Hình 3. Hiệu quả theo thiết bị*

## 6. Phân tích doanh thu

**GMV theo ngành hàng:**

| Ngành hàng | GMV | Tỷ trọng | Đơn | Sản phẩm bán |
|---|---|---|---|---|
| electronics | 15.681.211.264 ₫ | 63.86% | 4.329 | 6.486 |
| home | 3.238.050.702 ₫ | 13.19% | 2.145 | 3.177 |
| fashion | 2.687.762.561 ₫ | 10.95% | 3.473 | 5.164 |
| sports | 1.672.832.371 ₫ | 6.81% | 1.450 | 2.120 |
| beauty | 1.098.467.675 ₫ | 4.47% | 2.261 | 3.305 |
| books | 177.582.172 ₫ | 0.72% | 689 | 1.003 |

![Hình 4. GMV theo ngành hàng](figures/04_revenue_by_category.png)

*Hình 4. GMV theo ngành hàng*

**GMV theo thành phố:**

| Thành phố | GMV | Tỷ trọng | Đơn |
|---|---|---|---|
| HCM | 7.930.641.679 ₫ | 32.30% | 4.135 |
| HN | 6.629.096.123 ₫ | 27.00% | 3.472 |
| DN | 2.494.041.701 ₫ | 10.16% | 1.238 |
| Hue | 1.592.228.432 ₫ | 6.48% | 786 |
| BD | 1.529.656.996 ₫ | 6.23% | 804 |
| HP | 1.486.736.746 ₫ | 6.05% | 804 |
| CT | 1.455.816.257 ₫ | 5.93% | 737 |
| Other | 1.437.688.811 ₫ | 5.85% | 726 |

![Hình 5. GMV theo thành phố](figures/05_revenue_by_city.png)

*Hình 5. GMV theo thành phố*

**Top 10 sản phẩm theo GMV:**

| Sản phẩm | Ngành hàng | GMV | Lượt xem | Đơn |
|---|---|---|---|---|
| p_00281 | electronics | 4.170.964.841 ₫ | 38.211 | 982 |
| p_00109 | electronics | 1.474.016.606 ₫ | 11.158 | 316 |
| p_00256 | electronics | 1.065.472.052 ₫ | 4.491 | 123 |
| p_00051 | electronics | 1.063.767.141 ₫ | 17.510 | 449 |
| p_00222 | electronics | 641.503.337 ₫ | 8.337 | 210 |
| p_00481 | fashion | 473.597.709 ₫ | 30.957 | 797 |
| p_00968 | home | 468.832.622 ₫ | 18.848 | 457 |
| p_01428 | sports | 403.063.088 ₫ | 12.314 | 312 |
| p_00879 | home | 364.051.233 ₫ | 8.837 | 214 |
| p_00097 | electronics | 360.802.656 ₫ | 6.480 | 165 |

![Hình 6. Top sản phẩm theo GMV](figures/10_top_products.png)

*Hình 6. Top sản phẩm theo GMV*

**GMV theo phương thức thanh toán:**

| Phương thức | GMV | Tỷ trọng | Đơn |
|---|---|---|---|
| cod | 10.795.942.858 ₫ | 43.96% | 5.596 |
| card | 6.366.810.607 ₫ | 25.93% | 3.246 |
| ewallet | 6.146.973.589 ₫ | 25.03% | 3.212 |
| bank_transfer | 1.246.179.691 ₫ | 5.07% | 648 |

![Hình 7. GMV theo phương thức thanh toán](figures/14_payment_methods.png)

*Hình 7. GMV theo phương thức thanh toán*

**GMV theo nguồn truy cập:**

| Nguồn | GMV | Tỷ trọng | Đơn |
|---|---|---|---|
| google | 8.471.500.712 ₫ | 34.50% | 5.291 |
| facebook | 6.352.403.795 ₫ | 25.87% | 3.947 |
| tiktok | 3.685.886.882 ₫ | 15.01% | 2.354 |
| direct | 3.581.516.079 ₫ | 14.59% | 2.288 |
| email | 1.260.143.680 ₫ | 5.13% | 811 |
| ads | 1.204.455.597 ₫ | 4.90% | 786 |

![Hình 8. GMV theo nguồn truy cập](figures/06_revenue_by_referrer.png)

*Hình 8. GMV theo nguồn truy cập*

## 7. Bỏ giỏ hàng và hành vi phiên

Tỷ lệ bỏ giỏ tổng thể là **63.40%**. Tỷ lệ này được tính trên các phiên có ít nhất một `add_to_cart` nhưng không có `purchase` thành công.

**Bỏ giỏ theo thiết bị:**

| Thiết bị | Phiên có giỏ | Bỏ giỏ | Tỷ lệ |
|---|---|---|---|
| mobile | 24.256 | 15.455 | 63.72% |
| web | 8.213 | 5.156 | 62.78% |
| tablet | 1.711 | 1.060 | 61.95% |

**Bỏ giỏ theo loại người dùng:**

| Loại người dùng | Phiên có giỏ | Bỏ giỏ | Tỷ lệ |
|---|---|---|---|
| new | 11.192 | 7.600 | 67.91% |
| returning | 22.988 | 14.071 | 61.21% |

![Hình 9. Tỷ lệ bỏ giỏ theo thiết bị và loại người dùng](figures/08_cart_abandonment.png)

*Hình 9. Tỷ lệ bỏ giỏ theo thiết bị và loại người dùng*

**Phân bố độ dài phiên:**

| Nhóm thời lượng | Số phiên | Tỷ trọng |
|---|---|---|
| <1m | 20.034 | 15.68% |
| 1-5m | 68.566 | 53.67% |
| 5-15m | 39.162 | 30.65% |

![Hình 10. Phân bố độ dài phiên](figures/09_session_duration.png)

*Hình 10. Phân bố độ dài phiên*

## 8. Lưu lượng theo thời gian

Ngày có GMV cao nhất là **2026-11-11** với 949.243.509 ₫ và 25.202 event. Dữ liệu trải trên 31 ngày.

**Các ngày gần nhất (tối đa 10):**

| Ngày | Event | Phiên | Người dùng | GMV | Đơn |
|---|---|---|---|---|---|
| 2026-11-22 | 24.938 | 4.245 | 3.294 | 830.746.228 ₫ | 413 |
| 2026-11-23 | 25.452 | 4.343 | 3.358 | 839.597.832 ₫ | 437 |
| 2026-11-24 | 24.914 | 4.274 | 3.329 | 808.399.680 ₫ | 407 |
| 2026-11-25 | 25.007 | 4.267 | 3.301 | 776.555.820 ₫ | 436 |
| 2026-11-26 | 24.984 | 4.289 | 3.329 | 891.912.067 ₫ | 434 |
| 2026-11-27 | 25.425 | 4.335 | 3.324 | 697.248.579 ₫ | 376 |
| 2026-11-28 | 24.579 | 4.239 | 3.281 | 787.661.234 ₫ | 406 |
| 2026-11-29 | 24.990 | 4.227 | 3.287 | 775.061.522 ₫ | 401 |
| 2026-11-30 | 25.602 | 4.336 | 3.355 | 855.241.646 ₫ | 436 |
| 2026-12-01 | 46 | 12 | 12 | 4.213.746 ₫ | 3 |

![Hình 11. Lưu lượng và GMV theo ngày](figures/02_daily_traffic_revenue.png)

*Hình 11. Lưu lượng và GMV theo ngày*

Khung giờ có GMV cao nhất là **20:00 UTC** với 2.073.527.908 ₫. Đây là căn cứ để lên lịch khuyến mãi và phân bổ ngân sách vận hành.

![Hình 12. Lưu lượng và GMV theo giờ](figures/03_hourly_traffic_revenue.png)

*Hình 12. Lưu lượng và GMV theo giờ*

## 9. Tác động của bot, event lỗi và event muộn

Các KPI doanh thu và phễu **loại bot** khỏi denominator để tránh làm sai lệch tỷ lệ chuyển đổi. Tuy nhiên bot, event lỗi và event muộn vẫn được thống kê riêng vì chúng ảnh hưởng đến chi phí hạ tầng và độ tin cậy dữ liệu.

| Chỉ số | Giá trị |
|---|---|
| Event bot | 222.039 |
| Phiên bot | 7.103 |
| Tỷ trọng event bot | 22.76% |
| Event failed | 1.804 |
| Tỷ trọng event failed | 0.18% |
| GMV của purchase failed | 1.303.544.500 ₫ |
| Event đến muộn (> 1 giờ) | 16.400 |
| Tỷ trọng event đến muộn | 1.68% |
| Độ trễ ingestion trung bình | 219.205.28 ms |

![Hình 13. Tỷ trọng event cần chú ý](figures/12_quality_impact.png)

*Hình 13. Tỷ trọng event cần chú ý*

![Hình 14. Tỷ lệ event đến muộn theo ngày](figures/13_late_events_by_day.png)

*Hình 14. Tỷ lệ event đến muộn theo ngày*

## 10. Phát hiện và khuyến nghị

1. **Tập trung vào ngành hàng dẫn đầu:** electronics chiếm 63.86% GMV. Nên ưu tiên tồn kho, khuyến mãi và trang trí gian hàng cho nhóm này, đồng thời kiểm tra các ngành hàng có GMV thấp nhưng tiềm năng.
2. **Tối ưu phễu:** tỷ lệ chuyển đổi tổng thể là 9.94%. Tỷ lệ bỏ giỏ 63.40% cho thấy cần thử nghiệm nhắc lại giỏ hàng, mã giảm giá có thời hạn và đơn giản hóa bước thanh toán.
3. **Ưu tiên thiết bị:** tablet có tỷ lệ chuyển đổi cao nhất (10.66%). Cần kiểm tra tốc độ tải và trải nghiệm thanh toán trên thiết bị này trước khi tối ưu các thiết bị còn lại.
4. **Kênh hiệu quả:** google đóng góp 34.50% GMV. Nên đo thêm chi phí thu hút để tính ROAS thay vì chỉ nhìn GMV.
5. **Chất lượng dữ liệu:** 1.98% dòng bị loại và 1.68% event đến muộn. Cần giám sát các tỷ lệ này theo ngày; nếu tăng đột biến, kiểm tra producer, schema và đồng bộ thời gian.
6. **Bot traffic:** bot chiếm 22.76% event sạch. Cần có bộ lọc bot ở tầng ingestion và tách bot khỏi mọi KPI kinh doanh.

## 11. Giới hạn và hướng phát triển

- Dữ liệu là **synthetic** theo phân phối được thiết kế, dùng để chứng minh năng lực xử lý và tính đúng đắn của pipeline, không đại diện cho doanh nghiệp thật.
- Pipeline chạy local mode. Có thể mở rộng sang Spark standalone/YARN/Kubernetes mà không đổi logic khi dữ liệu tăng lên hàng chục triệu event.
- Có thể bổ sung Kafka + Structured Streaming để tính KPI gần thời gian thực, hoặc dashboard Superset/Grafana cho giai đoạn Presentation.
- Các KPI như LTV, cohort retention, ROAS cần thêm dữ liệu chi phí marketing và lịch sử người dùng nhiều tháng.

## 12. Tái lập kết quả

```bash
# Build image
docker compose build pipeline

# Chạy đầy đủ 1 triệu event
docker compose run --rm pipeline ./src/run_pipeline.sh --events 1000000

# Hoặc dùng make
make full
```

Kết quả chi tiết nằm trong `data/analytics/` (CSV/JSON), biểu đồ trong `docs/figures/`, báo cáo này được sinh bởi `src/build_report.py`.

## Phụ lục: file kết quả

| File | Nội dung |
|---|---|
| quality_metrics.json | Số dòng, lý do loại, tỷ lệ bot/failed/late |
| kpi_summary.json | KPI tổng quan |
| funnel.csv | Phễu theo phiên |
| daily_metrics.csv | Lưu lượng và doanh thu theo ngày |
| hourly_metrics.csv | Lưu lượng và doanh thu theo giờ |
| revenue_by_*.csv | GMV theo ngành hàng, thành phố, thiết bị, kênh, thanh toán |
| top_products.csv | Top sản phẩm theo GMV |
| cart_abandonment_by_*.csv | Bỏ giỏ theo thiết bị, thành phố, loại người dùng |
| session_duration_distribution.csv | Phân bố độ dài phiên |
| late_events_by_day.csv | Tỷ lệ event đến muộn theo ngày |
