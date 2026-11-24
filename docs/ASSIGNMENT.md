# Bảng phân công và đóng góp (nhóm 3 người)

> Điền tên vào cột "Thành viên". Phần này phải nộp cùng báo cáo.

| Thành viên | Vai trò chính | File/đóng góp cụ thể | Tỷ lệ |
|---|---|---|---|
| SV 1 (Tên: …) | Thiết kế schema + sinh dữ liệu + producer | `src/data_generator.py`, `src/producer.py`, `data/sample/sample_events.json` | ~35% |
| SV 2 (Tên: …) | Hạ tầng Kafka + kiểm chứng + đo số liệu | `docker-compose.yml`, `Dockerfile.python`, `src/consumer_verify.py`, `logs/`, `data/results/` | ~35% |
| SV 3 (Tên: …) | Tài liệu + sơ đồ + web demo + tổng hợp kết quả | `README.md`, `src/web_app.py`, `docs/DATA_CONTRACT.md`, `docs/DEMO_SCENARIOS.md`, `docs/REPORT_OUTLINE.md`, `docs/RESULTS.md`, slide | ~30% |

## Ghi chú đóng góp thực tế

- Cả 3 cùng chạy thử 3 kịch bản và review báo cáo; mỗi người giải thích được phần của mình khi giảng viên hỏi.
- Quyết định kỹ thuật chung phải có lập luận trong báo cáo: chọn 6 partitions, key = `user_id`, `acks=all`, dữ liệu synthetic.
- Nếu dùng AI hỗ trợ (giải thích Kafka, gợi ý cấu trúc code, debug), ghi rõ ở đây:

| Công cụ | Mục đích sử dụng | Phần nhóm đã kiểm tra/chỉnh sửa |
|---|---|---|
| (ví dụ: ChatGPT) | (giải thích KRaft, gợi ý log format) | (đã tự sửa schema, tự chạy lại 3 kịch bản) |
