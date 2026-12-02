# Phân công, đóng góp và đối chiếu yêu cầu

## 1. Bảng phân công (nhóm 3 người)

> Điền tên thật vào cột "Thành viên" trước khi nộp.

| Thành viên | Vai trò chính | File/đóng góp cụ thể | Tỷ lệ |
|---|---|---|---|
| SV 1 (Tên: …) | Dữ liệu và Processing | `src/generate_events.py`, `src/schemas.py`, `src/spark_clean.py`, `data/sample/`, test generator/validation | ~35% |
| SV 2 (Tên: …) | Analytics và hạ tầng | `src/spark_kpi.py`, `src/spark_common.py`, `Dockerfile`, `docker-compose.yml`, `Makefile`, `src/run_pipeline.sh`, test KPI | ~35% |
| SV 3 (Tên: …) | Trực quan hóa, báo cáo, kiểm chứng | `src/make_charts.py`, `src/build_report.py`, `docs/`, README, chạy kịch bản demo, tổng hợp số liệu | ~30% |

### Ghi chú đóng góp thực tế

- Cả nhóm cùng chạy `make smoke`, `make full` và review báo cáo.
- Mỗi thành viên phải giải thích được phần mình phụ trách khi giảng viên hỏi.
- Các quyết định kỹ thuật chung cần có lập luận trong báo cáo:
  - Chọn Processing → Analytics thay vì ingestion/streaming.
  - Chọn Parquet + Spark SQL.
  - Dedup theo `event_id`, giữ bản ghi mới nhất.
  - Loại bot khỏi KPI doanh thu nhưng vẫn thống kê bot.
  - Event muộn bị gắn cờ, không bị loại.
  - Chọn 1 triệu event cho lần chạy chính.

## 2. Đối chiếu 8 yêu cầu bắt buộc

| Yêu cầu | Nội dung | Bằng chứng trong project |
|---|---|---|
| **5.1** | Quy trình, ranh giới, quan hệ trước/sau | `README.md` mục 1; `docs/DATA_CONTRACT.md` mục 1 |
| **5.2** | Bài toán và ít nhất 2 đặc trưng Big Data | `README.md` mục 2; `docs/DATA_CONTRACT.md`; 1M event, nhiều chiều, nhiễu |
| **5.3** | Input: nguồn, schema, số lượng, ví dụ | `docs/DATA_CONTRACT.md` mục 2; `data/sample/sample_events.json`; generator |
| **5.4** | Output: dữ liệu, KPI, định dạng, ví dụ | `docs/DATA_CONTRACT.md` mục 3–5; `data/analytics/`; `docs/ANALYTICS_RESULTS.md` |
| **5.5** | Công nghệ và lý do chọn | `README.md` mục 1–2; `docs/REPORT_OUTLINE.md` mục 2–4 |
| **5.6** | Sơ đồ luồng xử lý | Mermaid trong `README.md` mục 1; mô tả trong `docs/DATA_CONTRACT.md` |
| **5.7** | Demo/thực nghiệm có log, số liệu | `docs/DEMO_SCENARIOS.md`; log pipeline; `data/analytics/`; 14 biểu đồ |
| **5.8** | Tái lập: mã, cấu hình, hướng dẫn, dữ liệu mẫu | Dockerfile, docker-compose, Makefile, `requirements.txt`, seed, `docs/DEMO_SCENARIOS.md` |

## 3. Đối chiếu thang điểm

| Tiêu chí | Điểm | Cách đáp ứng |
|---|---|---|
| Mức độ hoàn thành hệ thống | 2,5 | Pipeline chạy end-to-end; raw → clean → rejected → KPI → charts → report |
| Thiết kế và triển khai kỹ thuật | 2,0 | Schema cố định, dedup, validation, Parquet partition, Docker, test |
| Thực nghiệm và bằng chứng | 2,0 | 1M event, log thời gian, quality metrics, 14 biểu đồ, báo cáo tự sinh |
| Đặc trưng Big Data và mở rộng | 1,5 | 1–5M event, Spark, partition, lập luận scale lên cluster |
| Phân tích kết quả và thảo luận | 1,0 | Insight theo phễu, ngành hàng, thiết bị, kênh; hạn chế và hướng phát triển |
| Chất lượng báo cáo và tái lập | 1,0 | README, data contract, dàn ý báo cáo, kịch bản demo, một lệnh chạy |

## 4. Sử dụng AI (nếu có)

> Ghi trung thực. Nếu không dùng, ghi "Không sử dụng".

| Công cụ | Mục đích sử dụng | Phần nhóm đã kiểm tra/chỉnh sửa |
|---|---|---|
| … | … | … |

## 5. Checklist trước khi nộp

- [ ] Điền tên thành viên và tỷ lệ thực tế.
- [ ] Chạy `make test` thành công.
- [ ] Chạy `make full` thành công, lưu log.
- [ ] Kiểm tra `docs/ANALYTICS_RESULTS.md` có số liệu mới nhất.
- [ ] Kiểm tra 14 biểu đồ trong `docs/figures/`.
- [ ] Chụp ảnh terminal/log làm minh chứng.
- [ ] Xuất báo cáo PDF theo dàn ý `docs/REPORT_OUTLINE.md`.
- [ ] Kiểm tra repo không chứa dữ liệu raw quá lớn hoặc file tạm.
- [ ] Ghi chú AI (nếu có).
