# Data contract — Sources → Ingestion (TMĐT)

## 1. Ranh giới phụ trách (Yêu cầu 5.1)

- **Bắt đầu:** trước lời gọi `producer.send()` trong `src/producer.py`.
- **Kết thúc:** sau khi broker trả ack cho bản ghi (topic `ecom.events.raw`).
- **Không làm:** lưu Data Lake, làm sạch/tổng hợp, dashboard. Đây là việc của nhóm `Ingestion → Storage` và các nhóm sau.
- **Quan hệ với nhóm sau:** nhóm Storage đọc `ecom.events.raw`; khóa phân vùng là `user_id`, giá trị là JSON theo schema dưới đây.

## 2. Input (Yêu cầu 5.3)

| Thuộc tính | Mô tả |
|---|---|
| Nguồn | `src/data_generator.py` — 50 phiên người dùng giả lập, 4 danh mục, 12 sản phẩm |
| Cách thu | Producer Python đẩy qua Kafka, key = `user_id` |
| Định dạng | JSON (UTF-8), mỗi dòng một sự kiện |
| Quy mô | normal 100 evt/s, peak 200 evt/s, flash 500 evt/s (burst) |
| Tốc độ phát sinh | 100 → 500 sự kiện/giây; flash sale tăng 2,5 lần |
| Số lượng mẫu nộp | 100 bản ghi trong `data/sample/sample_events.json` |
| Ước tính Volume | 200 evt/s × 86.400 ≈ **17,3 triệu bản ghi/ngày** (~vài GB/ngày) |

### Schema bản ghi

| Trường | Kiểu | Ví dụ | Ý nghĩa |
|---|---|---|---|
| `event_id` | string | `evt-000000001` | Định danh duy nhất, dùng để dedupe ở nhóm sau |
| `seq` | int | `1` | Số thứ tự tăng dần, dùng để phát hiện mất gói khi kiểm chứng |
| `scenario` | string | `flash` | Nhãn kịch bản tải, consumer lọc theo trường này |
| `event_type` | enum | `add_to_cart` | `view_product`, `search`, `add_to_cart`, `checkout`, `purchase` |
| `user_id` | string | `u_1024` | Mã người dùng giả, cũng là Kafka key |
| `session_id` | string | `s_0021_4821` | Mã phiên truy cập |
| `product_id` | string | `p_1001` | Mã sản phẩm |
| `category` | enum | `electronics` | `electronics`, `fashion`, `home`, `beauty` |
| `price` | int | `1290000` | Đơn giá (VNĐ) |
| `quantity` | int | `1` | Số lượng |
| `status` | enum | `success` | `success` hoặc `failed` (5% checkout/purchase thất bại) |
| `device` | enum | `mobile` | `mobile`, `web`, `tablet` |
| `city` | string | `HCM` | Khu vực |
| `is_bot` | bool | `false` | ~1% sự kiện nhiễu/bot → thể hiện **Veracity** |
| `producer_ts_ms` | int | `1763974262150` | Timestamp gửi (ms), dùng đo ack latency & E2E latency |
| `ts` | string | `2026-11-24T09:31:02.150Z` | Thời gian sự kiện (ISO 8601, UTC) |

### Ví dụ một bản ghi

```json
{
  "event_id": "evt-000000123",
  "seq": 123,
  "scenario": "normal",
  "event_type": "add_to_cart",
  "user_id": "u_1024",
  "session_id": "s_0021_4821",
  "product_id": "p_1001",
  "category": "electronics",
  "price": 1290000,
  "quantity": 1,
  "status": "success",
  "device": "mobile",
  "city": "HCM",
  "is_bot": false,
  "producer_ts_ms": 1763974262150,
  "ts": "2026-11-24T09:31:02.150Z"
}
```

## 3. Output (Yêu cầu 5.4)

| Thuộc tính | Giá trị |
|---|---|
| Đối tượng | Topic Kafka `ecom.events.raw` |
| Partitions | 6 (cho phép tăng consumer song song) |
| Key | `user_id` (các sự kiện cùng user đi cùng partition) |
| Value | JSON như schema trên |
| Log đầu ra | `logs/producer_<scenario>.log` (per-second throughput, ack p95) |
| Số liệu đầu ra | `data/results/producer_<scenario>.json`, `data/results/consumer_<scenario>.json` |
| Bảng tổng hợp | `docs/RESULTS.md` |

Ví dụ dòng log thành công:

```text
2026-11-24 09:31:03,102 | INFO | sec=006 target=500 sent_sec=500 acked_total=2100 ack_p95_ms=11.4 loop_ms=42.7
```

## 4. Đặc trưng Big Data bắt buộc (Yêu cầu 5.2)

| Đặc trưng | Bằng chứng trong project |
|---|---|
| **Velocity** | 100 → 200 → 500 evt/s; log theo từng giây trong `logs/producer_*.log` |
| **Volume** | ~17,3 triệu bản ghi/ngày ở 200 evt/s → không thể xử lý bằng một file Pandas |
| **Variety** *(bonus)* | Clickstream + giao dịch + trạng thái thiết bị trong cùng một luồng JSON |
| **Veracity** *(bonus)* | `is_bot`, `status=failed` → nhóm sau phải lọc trước khi tính KPI |
| **Value** *(bonus)* | Output dùng để tính GMV, conversion rate, AOV ở nhóm Analytics |

## 5. Công nghệ và vai trò (Yêu cầu 5.5)

| Công nghệ | Vai trò / lý do chọn |
|---|---|
| Python + `kafka-python` | Sinh sự kiện mô phỏng, kiểm soát tốc độ và burst; client thuần Python, dễ cài |
| Apache Kafka (KRaft) | Tách nguồn và tiêu dùng, đệm được tải cao; không cần Zookeeper → dựng nhanh |
| 6 partitions | Cho phép tăng số consumer khi tải tăng (lập luận scale) |
| Docker Compose | Môi trường tái lập: một lệnh có Kafka + producer + consumer |
| `acks=all`, `retries=3` | Đảm bảo bản ghi tới broker, giảm mất dữ liệu |

## 6. Kiểm chứng (Yêu cầu 5.7)

`src/consumer_verify.py` dùng `auto_offset_reset=earliest` + `group_id` mới mỗi lần chạy, nên luôn đọc lại từ đầu topic. Consumer:

- Đếm `received`, `unique`, `duplicates`, `missing` (so trên `seq`).
- Đo độ trễ **Producer → Broker** = `msg.timestamp - producer_ts_ms` (dùng được cả khi consumer đọc lại từ đầu).
- `replay_e2e_*` = thời gian nhận trừ `producer_ts_ms`, chỉ để tham khảo vì bao gồm cả lúc consumer chưa chạy.
- Thống kê `event_types`, `statuses`, `bot_events`.

Kết quả mẫu và cách đọc nằm trong `docs/DEMO_SCENARIOS.md`.
