# Dàn ý báo cáo (đúng cấu trúc Mục 6 của đề)

Khuyến nghị ~30 trang A4 (không tính bìa, mục lục, tài liệu tham khảo, phụ lục).

## Trang bìa + Tóm tắt

- Tên đề tài: *Xây dựng luồng thu thập sự kiện hành vi người dùng và giao dịch realtime trên sàn thương mại điện tử*.
- Học phần, lớp, 3 thành viên, phân công thực tế (xem `ASSIGNMENT.md`).
- Tóm tắt 150–250 từ: bài toán, pipeline `Sources → Ingestion`, Kafka + Python, dữ liệu synthetic 100–500 evt/s, kết quả throughput/latency, không mất gói.

## 1. Giới thiệu

- Bối cảnh: sàn TMĐT phát sinh clickstream + giao dịch liên tục.
- Mục tiêu: đưa dữ liệu vào Kafka ổn định, đo được tốc độ/độ trễ, làm đầu vào cho nhóm Storage.
- Câu hỏi kỹ thuật: giữ được bao nhiêu evt/s khi flash sale? Có mất gói không? Cấu hình partition nào đủ?

## 2. Cơ sở và công nghệ liên quan

- Khái niệm 5V, cụ thể: Velocity, Volume, Variety, Veracity, Value.
- Kafka: topic, partition, key, producer ack, consumer group, offset, earliest.
- so sánh ngắn: batch (file CSV) vs streaming (Kafka) → chọn streaming vì cần tốc độ phát sinh cao.

## 3. Dữ liệu và yêu cầu

- Copy bảng schema và ví dụ từ `DATA_CONTRACT.md`.
- Ghi rõ dữ liệu **synthetic**, 50 session, 12 sản phẩm, 4 danh mục.
- Input/output, data contract, ranh giới với nhóm sau.
- Đặc trưng Big Data: ít nhất 2 (Velocity + Volume), thêm Veracity/Value.

## 4. Thiết kế hệ thống

- Sơ đồ data-flow (vẽ bằng draw.io):

```text
[Generator Python] -> [Producer: key=user_id] -> [Kafka ecom.events.raw, 6 partitions]
                                                       |
                                                       +-> [Consumer verify: earliest, group mới]
                                                       +-> (nhóm sau) Ingestion -> Storage
```

- Bảng công nghệ kèm **lý do chọn** (chép từ mục 5 của `DATA_CONTRACT.md`).
- Cấu hình chính: `acks=all`, `retries=3`, `linger_ms=10`, 6 partitions, KRaft single broker.

## 5. Cài đặt và triển khai

- `docker compose up -d --wait kafka`.
- Giải thích 2 listener: `localhost:9092` cho host, `kafka:9094` cho container.
- Cách chạy producer/consumer/analyze (copy từ README).
- Xử lý lỗi: `NoBrokersAvailable`, profile, topic chưa có data.

## 6. Thực nghiệm và đánh giá

- 3 kịch bản normal/peak/flash (xem `DEMO_SCENARIOS.md`).
- Tiêu chí: achieved rate, ack p95, missing seq, duplicates, Producer→Broker p95 (`replay_e2e_*` chỉ tham khảo).
- Bảng kết quả từ `docs/RESULTS.md` + biểu đồ `throughput.png`.
- Phân tích: tại sao missing = 0; latency tăng thế nào khi burst; với 6 partitions thì scale ra sao.

## 7. Kết quả demo

- Chèn ảnh log producer, log consumer, `kafka-console-consumer`, `docker compose ps`.
- Mô tả luồng demo: sinh dữ liệu → gửi → ack → consumer đọc từ earliest → bảng số liệu.

## 8. Thảo luận

- Điểm mạnh: tái lập bằng 1 lệnh Docker; có consumer tự kiểm chứng; burst 500 evt/s.
- Hạn chế: mới 1 broker (single point of failure), dữ liệu mô phỏng chưa có độ trễ mạng thật, chưa đo với consumer group > 1.
- Bài học: chọn `key=user_id` giúp giữ thứ tự per-user; `seq` giúp phát hiện mất gói; `producer_ts_ms` giúp đo E2E mà không cần đồng hồ tập trung.
- Hướng cải tiến: tăng 3 broker, thêm Schema Registry, đẩy sang nhóm Storage lưu Parquet partition theo ngày/danh mục.

## 9. Kết luận

- Đạt mục tiêu: pipeline chạy, output đúng topic, có bằng chứng số liệu.
- Kết quả chính: bảng throughput/latency, missing = 0.
- Khả năng tích hợp: `ecom.events.raw` sẵn sàng làm input cho `Ingestion → Storage`.

## Tài liệu tham khảo

- Apache Kafka documentation — KRaft, producer config, consumer groups.
- `kafka-python` documentation.
- Giáo trình/slides Big Data của học phần (phần streaming & Kafka).

## Phụ lục

- `README.md` (hướng dẫn chạy), `docker-compose.yml`, `requirements.txt`.
- Schema + 100 bản ghi mẫu (`data/sample/sample_events.json`).
- Log + JSON kết quả (`logs/`, `data/results/`).
- Bảng phân công `ASSIGNMENT.md`.
- **Khai báo AI** (nếu có dùng): công cụ, mục đích, phần nhóm đã kiểm tra/chỉnh sửa.

## Checklist 8 yêu cầu bắt buộc (Mục 5)

| Yêu cầu | Đã có ở đâu |
|---|---|
| 5.1 Quy trình & ranh giới | `DATA_CONTRACT.md` mục 1 |
| 5.2 Bài toán + ≥2 đặc trưng Big Data | `DATA_CONTRACT.md` mục 4 |
| 5.3 Input (nguồn, schema, quy mô, tốc độ, ví dụ) | `DATA_CONTRACT.md` mục 2 |
| 5.4 Output (topic, format, ví dụ) | `DATA_CONTRACT.md` mục 3 |
| 5.5 Công nghệ + lý do chọn | `DATA_CONTRACT.md` mục 5 |
| 5.6 Sơ đồ luồng xử lý | `REPORT_OUTLINE.md` mục 4 (vẽ lại thành ảnh) |
| 5.7 Demo/thực nghiệm + số liệu | `DEMO_SCENARIOS.md`, `docs/RESULTS.md` |
| 5.8 Khả năng tái lập | `README.md`, `docker-compose.yml`, `requirements.txt`, script sinh dữ liệu |
