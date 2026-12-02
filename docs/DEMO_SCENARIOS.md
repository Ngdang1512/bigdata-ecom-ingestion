# Kịch bản demo và kiểm chứng

## 1. Chuẩn bị

```bash
# Kiểm tra Docker
docker info --format 'CPUs={{.NCPU}} Mem={{.MemTotal}}'

# Build image
make build

# Kiểm tra phiên bản trong container
docker compose run --rm pipeline bash -lc \
  'python --version && java -version && python -c "import pyspark; print(pyspark.__version__)"'
```

Kỳ vọng: Python 3.11, OpenJDK 17, PySpark 3.5.1.

---

## 2. Kịch bản 1 — Unit test

```bash
make test
```

Kỳ vọng:

```text
10 passed
```

Test kiểm tra:

- Generator đúng số event, có session, purchase sau checkout.
- Có duplicate event_id và nhiều loại dirty.
- CLI ghi Parquet + `generation_stats.json` + sample.
- Không ghi đè output nếu thiếu `--overwrite`.
- Spark validation: null user, net amount âm, thiếu order id, status null bị loại;
  late event bị gắn cờ nhưng vẫn hợp lệ.
- UI Streamlit render được với KPI hiện có (test tự bỏ qua nếu thiếu Streamlit).

---

## 3. Kịch bản 2 — Smoke test 20.000 event

```bash
make smoke
```

Thời gian kỳ vọng: 1–3 phút.

Kỳ vọng output:

```text
[1/5] Generating 20000 events...
[2/5] Cleaning and validating with Spark...
[3/5] Computing business KPIs with Spark SQL...
[4/5] Rendering charts...
[5/5] Building Markdown report...
Pipeline finished in ...s.
```

Kiểm tra:

```bash
ls data/analytics
ls docs/figures
head -30 docs/ANALYTICS_RESULTS.md
```

Số dòng kỳ vọng:

- `raw_rows` = 20.000.
- `duplicate_rows_removed` > 0.
- `rejected_rows` > 0.
- `clean_rows` = raw − duplicate − rejected.
- Có đủ 14 file PNG.

---

## 4. Kịch bản 3 — Full 1.000.000 event

```bash
make full
```

Thời gian kỳ vọng: 5–15 phút tùy máy.

Kiểm tra:

```bash
python - <<'PY'
import json
m = json.load(open('data/raw/generation_stats.json'))
q = json.load(open('data/analytics/quality_metrics.json'))
k = json.load(open('data/analytics/kpi_summary.json'))
print('generated', m['events'], 'events')
print('raw', q['raw_rows'], 'clean', q['clean_rows'], 'rejected', q['rejected_rows'])
print('sessions', k['sessions'], 'orders', k['orders'], 'GMV', k['gmv_vnd'])
print('throughput', m['events_per_second'], 'events/s')
PY
```

Kỳ vọng:

- `generated = 1.000.000`.
- `clean_rows` xấp xỉ 97–98% raw.
- `orders > 0`, `gmv_vnd > 0`.
- Có dữ liệu partition theo ngày.

---

## 5. Kịch bản 4 — Tăng nhiễu dữ liệu

Mục tiêu: chứng minh pipeline không "hard-code" tỷ lệ lỗi.

```bash
docker compose run --rm pipeline ./src/run_pipeline.sh \
  --events 200000 --users 5000 --products 500 --days 10 \
  --dirty-rate 0.10 --duplicate-rate 0.02 --late-rate 0.05
```

Kỳ vọng:

- Số dòng rejected tăng mạnh.
- `rejection_by_reason` có đủ các nhóm lỗi.
- KPI vẫn chạy, không crash.
- Biểu đồ chất lượng thay đổi tương ứng.

Dùng kết quả này để so sánh trong phần thực nghiệm.

---

## 6. Kịch bản 5 — Scale lên 5 triệu event (tùy chọn)

```bash
docker compose run --rm pipeline ./src/run_pipeline.sh \
  --events 5000000 --users 50000 --products 5000 --days 60
```

Lưu ý:

- Cần ít nhất 8 GB RAM cho Docker, nên tăng `SPARK_DRIVER_MEMORY=4g` nếu máy đủ RAM.
- Thời gian có thể 20–40 phút.
- Ghi lại thời gian và kích thước dữ liệu để so sánh scale.

```bash
SPARK_DRIVER_MEMORY=4g docker compose run --rm pipeline \
  ./src/run_pipeline.sh --events 5000000
```

---

## 7. Kịch bản 6 — UI Streamlit (tùy chọn)

```bash
# Build image và chạy UI nền
make ui

# Kiểm tra container
docker compose ps ui

# Health check
curl -fsS http://localhost:8501/_stcore/health

# Xem log
make ui-logs

# Dừng UI
make ui-stop
```

Mở `http://localhost:8501`, kiểm tra:

- 9 thẻ KPI: GMV, đơn hàng, AOV, conversion, người dùng, phiên, bỏ giỏ, mua lại, bot.
- Tab **Tổng quan**: phễu, GMV theo ngày, hiệu năng pipeline.
- Tab **Doanh thu**: GMV theo ngành hàng, thành phố, kênh, thiết bị, thanh toán.
- Tab **Hành vi**, **Chất lượng**, **Biểu đồ**, **Báo cáo**.
- Nút **Làm mới dữ liệu** và **Tải báo cáo Markdown**.

UI chỉ đọc `data/analytics`, `docs/figures` và `docs/ANALYTICS_RESULTS.md`.
Chạy lại pipeline rồi bấm **Làm mới dữ liệu** để thấy kết quả mới.

---

## 8. Kịch bản demo thuyết trình (5–7 phút)

1. **Mở README** (30 giây): nêu scope Processing → Analytics và kiến trúc.
2. **Chạy smoke** (1–2 phút) hoặc dùng kết quả full đã có.
3. **Chỉ vào log**:
   - Số event sinh.
   - Dedup.
   - Rejected.
   - Clean.
4. **Mở `data/analytics/funnel.csv`**: giải thích phễu.
5. **Mở `kpi_summary.json`**: GMV, AOV, conversion, abandonment.
6. **Mở 3 biểu đồ**: phễu, GMV ngành hàng, chất lượng dữ liệu.
7. **Mở `docs/ANALYTICS_RESULTS.md`**: báo cáo tự sinh.
8. **Mở `data/processed/rejected`**: chứng minh dòng lỗi được tách riêng.
9. **Mở UI** (`make ui` → `http://localhost:8501`) nếu muốn demo trực quan.
10. **Nêu scale**: 1M hiện tại, 5M chỉ đổi tham số; local mode → cluster không đổi logic.

---

## 9. Bằng chứng cần lưu

| Bằng chứng | Đường dẫn |
|---|---|
| Ảnh terminal chạy full | `docs/evidence/terminal_full.png` (tự chụp) |
| Log pipeline | lưu output terminal vào `docs/evidence/pipeline_full.log` |
| KPI | `data/analytics/kpi_summary.json` |
| Chất lượng | `data/analytics/quality_metrics.json` |
| Dữ liệu mẫu | `data/sample/sample_events.json` |
| Biểu đồ | `docs/figures/*.png` |
| Báo cáo | `docs/ANALYTICS_RESULTS.md` |
| Test | output `make test` |
| UI (tùy chọn) | ảnh chụp `http://localhost:8501` |

Gợi ý lưu log:

```bash
mkdir -p docs/evidence
make full 2>&1 | tee docs/evidence/pipeline_full.log
```

---

## 10. Xử lý sự cố

| Lỗi | Nguyên nhân | Cách xử lý |
|---|---|---|
| `Package openjdk-17-jre-headless has no installation candidate` | Base image Debian mới | Dùng `python:3.11-slim-bookworm` (đã pin trong Dockerfile) |
| `Object of type date is not JSON serializable` | Cột `dt` kiểu date | Đã chuyển `str()` trong `spark_kpi.py` |
| Spark chậm/OOM | Driver memory thấp | Tăng `SPARK_DRIVER_MEMORY=4g`, giảm shuffle partitions nếu cần |
| Output cũ lẫn dữ liệu mới | Chưa xóa thư mục | Pipeline tự xóa `data/raw/events_raw`; generator có `--overwrite` |
| Docker hết RAM | 1M event + cache | Tăng RAM Docker lên 8–10 GB, đóng ứng dụng khác |
| Report thiếu biểu đồ | Chưa chạy `make_charts` | Chạy `run_pipeline.sh --skip-generate --skip-clean --skip-kpi` |
| Test import lỗi | Chạy sai working dir | Dùng `make test` hoặc `docker compose run --rm pipeline pytest -q` |
| UI báo thiếu KPI | Chưa chạy pipeline | Chạy `make full` hoặc `make smoke`, rồi bấm **Làm mới dữ liệu** |
| Cổng 8501 bị chiếm | Có app khác đang dùng | Chạy `UI_PORT=8601 make ui` và mở cổng mới |
| UI lỗi sau khi sửa code | Image chưa build lại | Chạy `make ui` (target có `--build`) |
