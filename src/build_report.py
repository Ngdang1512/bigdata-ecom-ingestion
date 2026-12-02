"""Build the Markdown analytics report from Spark outputs.

The report is fully regenerated from ``data/analytics`` so numbers in the text
and tables always match the latest pipeline run.
"""
from __future__ import annotations

import argparse
import json
from pathlib import Path
from typing import Any, Iterable, Optional

import pandas as pd


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--analytics", type=Path, default=Path("data/analytics"))
    parser.add_argument("--figures", type=Path, default=Path("docs/figures"))
    parser.add_argument("--out", type=Path, default=Path("docs/ANALYTICS_RESULTS.md"))
    return parser.parse_args()


def load_json(path: Path) -> dict:
    if not path.exists():
        return {}
    return json.loads(path.read_text(encoding="utf-8"))


def load_csv(path: Path) -> Optional[pd.DataFrame]:
    if not path.exists():
        return None
    return pd.read_csv(path)


def n(value: Any) -> str:
    try:
        return f"{int(round(float(value))):,}".replace(",", ".")
    except (TypeError, ValueError):
        return str(value)


def vnd(value: Any) -> str:
    try:
        return f"{int(round(float(value))):,} ₫".replace(",", ".")
    except (TypeError, ValueError):
        return str(value)


def pct(value: Any, digits: int = 2) -> str:
    try:
        return f"{float(value) * 100:.{digits}f}%"
    except (TypeError, ValueError):
        return str(value)


def num(value: Any, digits: int = 2) -> str:
    try:
        return f"{float(value):,.{digits}f}".replace(",", ".")
    except (TypeError, ValueError):
        return str(value)


def human_bytes(value: Any) -> str:
    try:
        size = float(value)
    except (TypeError, ValueError):
        return str(value)
    for unit in ["B", "KB", "MB", "GB", "TB"]:
        if abs(size) < 1024 or unit == "TB":
            return f"{size:.1f} {unit}"
        size /= 1024
    return f"{size:.1f} TB"


def md_table(headers: Iterable[str], rows: Iterable[Iterable[Any]]) -> str:
    headers = list(headers)
    lines = [
        "| " + " | ".join(str(h) for h in headers) + " |",
        "|" + "|".join(["---"] * len(headers)) + "|",
    ]
    for row in rows:
        lines.append(
            "| " + " | ".join(str(cell).replace("|", "\\|") for cell in row) + " |"
        )
    return "\n".join(lines)


def figure(figures: Path, filename: str, caption: str) -> str:
    path = figures / filename
    if not path.exists():
        return f"> _Thiếu biểu đồ `{filename}`._\n"
    return f"![{caption}](figures/{filename})\n\n*{caption}*\n"


def top_share(df: pd.DataFrame, value_col: str = "gmv_vnd") -> tuple[str, float]:
    if df is None or df.empty:
        return "n/a", 0.0
    row = df.iloc[0]
    total = float(df[value_col].sum()) or 1.0
    return str(row.iloc[0]), float(row[value_col]) / total


def main() -> None:
    args = parse_args()
    kpi = load_json(args.analytics / "kpi_summary.json")
    quality = load_json(args.analytics / "quality_metrics.json")
    run = load_json(args.analytics / "pipeline_run.json")
    funnel = load_csv(args.analytics / "funnel.csv")
    daily = load_csv(args.analytics / "daily_metrics.csv")
    hourly = load_csv(args.analytics / "hourly_metrics.csv")
    categories = load_csv(args.analytics / "revenue_by_category.csv")
    devices = load_csv(args.analytics / "revenue_by_device.csv")
    cities = load_csv(args.analytics / "revenue_by_city.csv")
    referrers = load_csv(args.analytics / "revenue_by_referrer.csv")
    payments = load_csv(args.analytics / "revenue_by_payment_method.csv")
    top_products = load_csv(args.analytics / "top_products.csv")
    abandonment_device = load_csv(args.analytics / "cart_abandonment_by_device.csv")
    abandonment_user = load_csv(args.analytics / "cart_abandonment_by_user_type.csv")
    conversion_device = load_csv(args.analytics / "conversion_by_device.csv")
    conversion_user = load_csv(args.analytics / "conversion_by_user_type.csv")
    durations = load_csv(args.analytics / "session_duration_distribution.csv")
    impact = load_csv(args.analytics / "quality_impact.csv")

    if not kpi:
        raise SystemExit(
            f"Missing {args.analytics / 'kpi_summary.json'}; run spark_kpi.py first."
        )

    gmv = float(kpi.get("gmv_vnd", 0) or 0)
    orders = int(kpi.get("orders", 0) or 0)
    sessions = int(kpi.get("sessions", 0) or 0)
    users = int(kpi.get("users", 0) or 0)
    clean_events = int(kpi.get("clean_events", 0) or 0)
    top_category, top_category_share = top_share(categories)
    top_city, top_city_share = top_share(cities)
    top_referrer, top_referrer_share = top_share(referrers)

    best_device = None
    if conversion_device is not None and not conversion_device.empty:
        best_device = conversion_device.sort_values("conversion_rate", ascending=False).iloc[0]
    device_share = {}
    if devices is not None and not devices.empty:
        total = float(devices["gmv_vnd"].sum()) or 1.0
        device_share = {
            str(row["device"]): float(row["gmv_vnd"]) / total for _, row in devices.iterrows()
        }

    best_hour = None
    if hourly is not None and not hourly.empty:
        best_hour = hourly.sort_values("gmv_vnd", ascending=False).iloc[0]
    best_day = None
    if daily is not None and not daily.empty:
        best_day = daily.sort_values("gmv_vnd", ascending=False).iloc[0]

    report: list[str] = []
    report.append("# Phân tích dữ liệu hành vi thương mại điện tử bằng PySpark")
    report.append("")
    report.append(
        "> Báo cáo được sinh tự động từ pipeline batch "
        "`generate → clean → KPI → charts`. Toàn bộ số liệu lấy từ "
        "`data/analytics/`, không chỉnh tay."
    )
    report.append("")

    report.append("## 1. Tóm tắt điều hành")
    report.append("")
    report.append(
        f"Pipeline xử lý **{n(kpi.get('business_events', 0))} event nghiệp vụ** "
        f"(**{n(clean_events)} event sạch**, đã loại bot khỏi KPI doanh thu) "
        f"trong giai đoạn **{kpi.get('date_min', '?')} → {kpi.get('date_max', '?')}**. "
        f"Dữ liệu đại diện cho **{n(users)} người dùng**, **{n(sessions)} phiên** "
        f"và **{n(orders)} đơn hàng thành công**."
    )
    report.append("")
    report.append(
        f"- **GMV:** {vnd(gmv)}; **AOV:** {vnd(kpi.get('aov_vnd', 0))}; "
        f"**GMV/người dùng:** {vnd(kpi.get('gmv_per_user_vnd', 0))}."
    )
    report.append(
        f"- **Tỷ lệ chuyển đổi theo phiên:** {pct(kpi.get('conversion_rate', 0))}; "
        f"**tỷ lệ mua lại:** {pct(kpi.get('repeat_purchase_rate', 0))}; "
        f"**tỷ lệ bỏ giỏ:** {pct(kpi.get('cart_abandonment_rate', 0))}."
    )
    report.append(
        f"- **Ngành hàng dẫn đầu:** {top_category} ({pct(top_category_share)} GMV); "
        f"**thành phố dẫn đầu:** {top_city} ({pct(top_city_share)} GMV); "
        f"**nguồn truy cập dẫn đầu:** {top_referrer} ({pct(top_referrer_share)} GMV)."
    )
    if best_device is not None:
        report.append(
            f"- **Thiết bị chuyển đổi tốt nhất:** {best_device['device']} "
            f"({pct(best_device['conversion_rate'])}); tỷ trọng GMV mobile "
            f"{pct(device_share.get('mobile', 0))}."
        )
    if best_hour is not None:
        report.append(
            f"- **Khung giờ doanh thu cao nhất:** {int(best_hour['event_hour'])}:00 UTC "
            f"({vnd(best_hour['gmv_vnd'])})."
        )
    report.append(
        f"- **Chất lượng dữ liệu:** loại {n(quality.get('rejected_rows', 0))} dòng lỗi "
        f"({pct(quality.get('rejection_rate', 0))}) và "
        f"{n(quality.get('duplicate_rows_removed', 0))} dòng trùng "
        f"({pct(quality.get('duplicate_rate', 0))})."
    )
    if run:
        stage = run.get("stage_seconds", {})
        sizes = run.get("sizes_bytes", {})
        report.append(
            f"- **Hiệu năng:** tổng pipeline {n(stage.get('total', 0))} giây; "
            f"raw {human_bytes(sizes.get('raw', 0))}, clean "
            f"{human_bytes(sizes.get('clean', 0))}. "
            f"Sinh dữ liệu đạt {num(run.get('generation', {}).get('events_per_second', 0), 1)} event/giây."
        )
    report.append("")

    report.append("## 2. Bài toán và kiến trúc xử lý")
    report.append("")
    report.append(
        "Hệ thống chuyển từ mô hình ingestion sang **Processing → Analytics**: "
        "dữ liệu event thô được sinh theo phiên với đầy đủ hành vi "
        "`search → view_product → add_to_cart → checkout → purchase`, "
        "sau đó được PySpark làm sạch, lưu dạng Parquet và tính KPI bằng Spark SQL."
    )
    report.append("")
    report.append(
        md_table(
            ["Tầng", "Công nghệ", "Vai trò"],
            [
                ["Nguồn dữ liệu", "Python generator", "Sinh event theo phiên, có nhiễu, trùng, event muộn, bot"],
                ["Raw storage", "Parquet", "Lưu event thô, partition theo file, nén Snappy"],
                ["Processing", "PySpark 3.5.1", "Dedup, validate, chuẩn hóa thời gian, tính amount"],
                ["Analytics", "Spark SQL + Parquet", "Funnel, GMV, AOV, conversion, abandonment, repeat purchase"],
                ["Presentation", "matplotlib + Markdown", "Biểu đồ PNG và báo cáo có thể tái lập"],
            ],
        )
    )
    report.append("")
    report.append(
        "**Lý do dùng Spark:** dữ liệu mục tiêu 1–5 triệu event, vượt quá mức phù hợp "
        "của pandas trên một máy. Spark xử lý song song, tận dụng partition và có thể "
        "mở rộng sang cluster mà không đổi logic KPI."
    )
    report.append("")

    if run:
        stage = run.get("stage_seconds", {})
        sizes = run.get("sizes_bytes", {})
        config = run.get("config", {})
        generation = run.get("generation", {})
        report.append("### 2.1. Hiệu năng lần chạy")
        report.append("")
        report.append(
            md_table(
                ["Stage", "Thời gian (giây)", "Ghi chú"],
                [
                    ["Generate", n(stage.get("generate", 0)), f"{num(generation.get('events_per_second', 0), 1)} event/giây"],
                    ["Spark clean", n(stage.get("clean", 0)), "Dedup + validate + ghi Parquet"],
                    ["Spark KPI", n(stage.get("kpi", 0)), "Nhiều phép groupBy/join trên dữ liệu sạch"],
                    ["Charts", n(stage.get("charts", 0)), "14 biểu đồ PNG"],
                    ["Report", n(stage.get("report", 0)), "Markdown tự sinh"],
                    ["Tổng", n(stage.get("total", 0)), "Bao gồm toàn bộ pipeline"],
                ],
            )
        )
        report.append("")
        report.append(
            md_table(
                ["Dataset", "Kích thước"],
                [
                    ["Raw Parquet", human_bytes(sizes.get("raw", 0))],
                    ["Clean Parquet", human_bytes(sizes.get("clean", 0))],
                    ["Rejected Parquet", human_bytes(sizes.get("rejected", 0))],
                    ["KPI CSV/JSON", human_bytes(sizes.get("analytics", 0))],
                    ["Figures", human_bytes(sizes.get("figures", 0))],
                ],
            )
        )
        report.append("")
        report.append(
            f"Cấu hình: {n(config.get('events', 0))} event, {n(config.get('users', 0))} user, "
            f"{n(config.get('products', 0))} sản phẩm, {n(config.get('days', 0))} ngày, "
            f"seed `{config.get('seed', '?')}`, driver `{config.get('spark_driver_memory', '?')}`, "
            f"{n(config.get('spark_shuffle_partitions', 0))} shuffle partitions."
        )
        report.append("")

    report.append("## 3. Dữ liệu và chất lượng dữ liệu")
    report.append("")
    report.append(
        md_table(
            ["Chỉ số", "Giá trị"],
            [
                ["Tổng dòng thô", n(quality.get("raw_rows", 0))],
                ["Dòng trùng bị loại", n(quality.get("duplicate_rows_removed", 0))],
                ["Sau dedup", n(quality.get("deduplicated_rows", 0))],
                ["Dòng không hợp lệ", n(quality.get("rejected_rows", 0))],
                ["Dòng sạch", n(quality.get("clean_rows", 0))],
                ["Tỷ lệ loại", pct(quality.get("rejection_rate", 0))],
                ["Tỷ lệ trùng", pct(quality.get("duplicate_rate", 0))],
                ["Người dùng phân biệt", n(quality.get("distinct_users", 0))],
                ["Phiên phân biệt", n(quality.get("distinct_sessions", 0))],
                ["Đơn hàng phân biệt", n(quality.get("distinct_orders", 0))],
                ["Độ trễ ingestion trung bình", f"{num(quality.get('avg_ingestion_delay_ms', 0))} ms"],
            ],
        )
    )
    report.append("")
    reasons = quality.get("rejection_by_reason", {})
    if reasons:
        report.append("**Lý do loại dòng:**")
        report.append("")
        report.append(
            md_table(
                ["Lý do", "Số dòng"],
                [[key, n(value)] for key, value in sorted(reasons.items(), key=lambda item: item[1], reverse=True)],
            )
        )
        report.append("")
    report.append(figure(args.figures, "11_data_quality.png", "Hình 1. Tổng quan làm sạch dữ liệu"))
    report.append(
        "Các quy tắc kiểm tra gồm: thiếu `event_id`/`user_id`, sai `event_type`, "
        "giá hoặc số lượng không dương, thời gian không hợp lệ, thiếu sản phẩm, "
        "net amount âm và trạng thái không hợp lệ. Dedup theo `event_id`, giữ bản ghi "
        "có `ingestion_time_ms` mới nhất."
    )
    report.append("")

    report.append("## 4. KPI tổng quan")
    report.append("")
    kpi_rows = [
        ("Event sạch", n(kpi.get("clean_events", 0))),
        ("Event nghiệp vụ (không bot)", n(kpi.get("business_events", 0))),
        ("Người dùng", n(kpi.get("users", 0))),
        ("Phiên", n(kpi.get("sessions", 0))),
        ("Phiên có mua thành công", n(kpi.get("purchase_sessions", 0))),
        ("Đơn hàng thành công", n(kpi.get("orders", 0))),
        ("GMV", vnd(gmv)),
        ("AOV", vnd(kpi.get("aov_vnd", 0))),
        ("GMV / người dùng", vnd(kpi.get("gmv_per_user_vnd", 0))),
        ("Tỷ lệ chuyển đổi", pct(kpi.get("conversion_rate", 0))),
        ("Tỷ lệ bỏ giỏ", pct(kpi.get("cart_abandonment_rate", 0))),
        ("Tỷ lệ mua lại", pct(kpi.get("repeat_purchase_rate", 0))),
        ("Event / phiên", num(kpi.get("avg_events_per_session", 0))),
        ("Độ dài phiên trung bình", f"{num(kpi.get('avg_session_duration_s', 0))} giây"),
        ("Độ dài phiên P50", f"{num(kpi.get('p50_session_duration_s', 0))} giây"),
        ("Độ dài phiên P95", f"{num(kpi.get('p95_session_duration_s', 0))} giây"),
    ]
    report.append(md_table(["KPI", "Giá trị"], kpi_rows))
    report.append("")

    report.append("## 5. Phễu chuyển đổi")
    report.append("")
    if funnel is not None and not funnel.empty:
        labels = {
            "view_product": "Xem sản phẩm",
            "add_to_cart": "Thêm giỏ hàng",
            "checkout": "Checkout",
            "purchase_success": "Mua thành công",
        }
        report.append(
            md_table(
                ["Bước", "Số phiên", "Tỷ lệ từ bước trước", "Tỷ lệ từ đầu phễu"],
                [
                    [
                        labels.get(row["step"], row["step"]),
                        n(row["sessions"]),
                        pct(row["rate_from_previous"]),
                        pct(row["rate_from_view"]),
                    ]
                    for _, row in funnel.iterrows()
                ],
            )
        )
        report.append("")
        first = funnel.iloc[0]
        last = funnel.iloc[-1]
        report.append(
            f"Chỉ **{pct(last['rate_from_view'])}** số phiên xem sản phẩm đi đến mua thành công. "
            f"Điểm rơi lớn nhất cần phân tích là bước từ xem sản phẩm sang thêm giỏ hàng "
            f"({pct(funnel.iloc[1]['rate_from_previous'])} đi tiếp)."
        )
        report.append("")
    report.append(figure(args.figures, "01_funnel.png", "Hình 2. Phễu chuyển đổi theo phiên"))
    if conversion_device is not None and not conversion_device.empty:
        report.append("**Chuyển đổi theo thiết bị:**")
        report.append("")
        report.append(
            md_table(
                ["Thiết bị", "Phiên", "Phiên mua", "Tỷ lệ chuyển đổi"],
                [
                    [row["device"], n(row["sessions"]), n(row["purchase_sessions"]), pct(row["conversion_rate"])]
                    for _, row in conversion_device.iterrows()
                ],
            )
        )
        report.append("")
    if conversion_user is not None and not conversion_user.empty:
        report.append("**Chuyển đổi theo loại người dùng:**")
        report.append("")
        report.append(
            md_table(
                ["Loại người dùng", "Phiên", "Phiên mua", "Tỷ lệ chuyển đổi"],
                [
                    [row["user_type"], n(row["sessions"]), n(row["purchase_sessions"]), pct(row["conversion_rate"])]
                    for _, row in conversion_user.iterrows()
                ],
            )
        )
        report.append("")
    report.append(figure(args.figures, "07_device_performance.png", "Hình 3. Hiệu quả theo thiết bị"))

    report.append("## 6. Phân tích doanh thu")
    report.append("")
    if categories is not None and not categories.empty:
        report.append("**GMV theo ngành hàng:**")
        report.append("")
        report.append(
            md_table(
                ["Ngành hàng", "GMV", "Tỷ trọng", "Đơn", "Sản phẩm bán"],
                [
                    [row["category"], vnd(row["gmv_vnd"]), pct(row["gmv_share"]), n(row["orders"]), n(row["units"])]
                    for _, row in categories.iterrows()
                ],
            )
        )
        report.append("")
    report.append(figure(args.figures, "04_revenue_by_category.png", "Hình 4. GMV theo ngành hàng"))
    if cities is not None and not cities.empty:
        report.append("**GMV theo thành phố:**")
        report.append("")
        report.append(
            md_table(
                ["Thành phố", "GMV", "Tỷ trọng", "Đơn"],
                [
                    [row["city"], vnd(row["gmv_vnd"]), pct(row["gmv_share"]), n(row["orders"])]
                    for _, row in cities.iterrows()
                ],
            )
        )
        report.append("")
    report.append(figure(args.figures, "05_revenue_by_city.png", "Hình 5. GMV theo thành phố"))
    if top_products is not None and not top_products.empty:
        report.append("**Top 10 sản phẩm theo GMV:**")
        report.append("")
        report.append(
            md_table(
                ["Sản phẩm", "Ngành hàng", "GMV", "Lượt xem", "Đơn"],
                [
                    [row["product_id"], row["category"], vnd(row["gmv_vnd"]), n(row["views"]), n(row["orders"])]
                    for _, row in top_products.head(10).iterrows()
                ],
            )
        )
        report.append("")
    report.append(figure(args.figures, "10_top_products.png", "Hình 6. Top sản phẩm theo GMV"))
    if payments is not None and not payments.empty:
        report.append("**GMV theo phương thức thanh toán:**")
        report.append("")
        report.append(
            md_table(
                ["Phương thức", "GMV", "Tỷ trọng", "Đơn"],
                [
                    [row["payment_method"], vnd(row["gmv_vnd"]), pct(row["gmv_share"]), n(row["orders"])]
                    for _, row in payments.iterrows()
                ],
            )
        )
        report.append("")
    report.append(figure(args.figures, "14_payment_methods.png", "Hình 7. GMV theo phương thức thanh toán"))
    if referrers is not None and not referrers.empty:
        report.append("**GMV theo nguồn truy cập:**")
        report.append("")
        report.append(
            md_table(
                ["Nguồn", "GMV", "Tỷ trọng", "Đơn"],
                [
                    [row["referrer"], vnd(row["gmv_vnd"]), pct(row["gmv_share"]), n(row["orders"])]
                    for _, row in referrers.iterrows()
                ],
            )
        )
        report.append("")
    report.append(figure(args.figures, "06_revenue_by_referrer.png", "Hình 8. GMV theo nguồn truy cập"))

    report.append("## 7. Bỏ giỏ hàng và hành vi phiên")
    report.append("")
    report.append(
        f"Tỷ lệ bỏ giỏ tổng thể là **{pct(kpi.get('cart_abandonment_rate', 0))}**. "
        "Tỷ lệ này được tính trên các phiên có ít nhất một `add_to_cart` nhưng không có "
        "`purchase` thành công."
    )
    report.append("")
    for title, df, label in [
        ("thiết bị", abandonment_device, "device"),
        ("loại người dùng", abandonment_user, "user_type"),
    ]:
        if df is not None and not df.empty:
            report.append(f"**Bỏ giỏ theo {title}:**")
            report.append("")
            header = "Thiết bị" if label == "device" else "Loại người dùng"
            report.append(
                md_table(
                    [header, "Phiên có giỏ", "Bỏ giỏ", "Tỷ lệ"],
                    [
                        [row[label], n(row["cart_sessions"]), n(row["abandoned_sessions"]), pct(row["abandonment_rate"])]
                        for _, row in df.iterrows()
                    ],
                )
            )
            report.append("")
    report.append(figure(args.figures, "08_cart_abandonment.png", "Hình 9. Tỷ lệ bỏ giỏ theo thiết bị và loại người dùng"))
    if durations is not None and not durations.empty:
        report.append("**Phân bố độ dài phiên:**")
        report.append("")
        total_sessions = int(durations["count"].sum()) or 1
        report.append(
            md_table(
                ["Nhóm thời lượng", "Số phiên", "Tỷ trọng"],
                [[row["bucket"], n(row["count"]), pct(row["count"] / total_sessions)] for _, row in durations.iterrows()],
            )
        )
        report.append("")
    report.append(figure(args.figures, "09_session_duration.png", "Hình 10. Phân bố độ dài phiên"))

    report.append("## 8. Lưu lượng theo thời gian")
    report.append("")
    if daily is not None and not daily.empty:
        report.append(
            f"Ngày có GMV cao nhất là **{best_day['dt']}** với {vnd(best_day['gmv_vnd'])} "
            f"và {n(best_day['events'])} event. Dữ liệu trải trên {len(daily)} ngày."
        )
        report.append("")
        report.append("**Các ngày gần nhất (tối đa 10):**")
        report.append("")
        report.append(
            md_table(
                ["Ngày", "Event", "Phiên", "Người dùng", "GMV", "Đơn"],
                [
                    [row["dt"], n(row["events"]), n(row["sessions"]), n(row["users"]), vnd(row["gmv_vnd"]), n(row["orders"])]
                    for _, row in daily.tail(10).iterrows()
                ],
            )
        )
        report.append("")
    report.append(figure(args.figures, "02_daily_traffic_revenue.png", "Hình 11. Lưu lượng và GMV theo ngày"))
    if hourly is not None and not hourly.empty:
        report.append(
            f"Khung giờ có GMV cao nhất là **{int(best_hour['event_hour'])}:00 UTC** "
            f"với {vnd(best_hour['gmv_vnd'])}. Đây là căn cứ để lên lịch khuyến mãi "
            "và phân bổ ngân sách vận hành."
        )
        report.append("")
    report.append(figure(args.figures, "03_hourly_traffic_revenue.png", "Hình 12. Lưu lượng và GMV theo giờ"))

    report.append("## 9. Tác động của bot, event lỗi và event muộn")
    report.append("")
    report.append(
        "Các KPI doanh thu và phễu **loại bot** khỏi denominator để tránh làm sai lệch "
        "tỷ lệ chuyển đổi. Tuy nhiên bot, event lỗi và event muộn vẫn được thống kê "
        "riêng vì chúng ảnh hưởng đến chi phí hạ tầng và độ tin cậy dữ liệu."
    )
    report.append("")
    report.append(
        md_table(
            ["Chỉ số", "Giá trị"],
            [
                ["Event bot", n(kpi.get("bot_events", 0))],
                ["Phiên bot", n(kpi.get("bot_sessions", 0))],
                ["Tỷ trọng event bot", pct(kpi.get("bot_event_share", 0))],
                ["Event failed", n(kpi.get("failed_events", 0))],
                ["Tỷ trọng event failed", pct(kpi.get("failed_event_share", 0))],
                ["GMV của purchase failed", vnd(kpi.get("failed_purchase_gmv_vnd", 0))],
                ["Event đến muộn (> 1 giờ)", n(kpi.get("late_events", 0))],
                ["Tỷ trọng event đến muộn", pct(kpi.get("late_event_share", 0))],
                ["Độ trễ ingestion trung bình", f"{num(kpi.get('avg_ingestion_delay_ms', 0))} ms"],
            ],
        )
    )
    report.append("")
    report.append(figure(args.figures, "12_quality_impact.png", "Hình 13. Tỷ trọng event cần chú ý"))
    report.append(figure(args.figures, "13_late_events_by_day.png", "Hình 14. Tỷ lệ event đến muộn theo ngày"))

    report.append("## 10. Phát hiện và khuyến nghị")
    report.append("")
    report.append(
        f"1. **Tập trung vào ngành hàng dẫn đầu:** {top_category} chiếm "
        f"{pct(top_category_share)} GMV. Nên ưu tiên tồn kho, khuyến mãi và "
        "trang trí gian hàng cho nhóm này, đồng thời kiểm tra các ngành hàng "
        "có GMV thấp nhưng tiềm năng."
    )
    report.append(
        f"2. **Tối ưu phễu:** tỷ lệ chuyển đổi tổng thể là {pct(kpi.get('conversion_rate', 0))}. "
        f"Tỷ lệ bỏ giỏ {pct(kpi.get('cart_abandonment_rate', 0))} cho thấy cần thử nghiệm "
        "nhắc lại giỏ hàng, mã giảm giá có thời hạn và đơn giản hóa bước thanh toán."
    )
    if best_device is not None:
        report.append(
            f"3. **Ưu tiên thiết bị:** {best_device['device']} có tỷ lệ chuyển đổi cao nhất "
            f"({pct(best_device['conversion_rate'])}). Cần kiểm tra tốc độ tải và trải nghiệm "
            "thanh toán trên thiết bị này trước khi tối ưu các thiết bị còn lại."
        )
    report.append(
        f"4. **Kênh hiệu quả:** {top_referrer} đóng góp {pct(top_referrer_share)} GMV. "
        "Nên đo thêm chi phí thu hút để tính ROAS thay vì chỉ nhìn GMV."
    )
    report.append(
        f"5. **Chất lượng dữ liệu:** {pct(quality.get('rejection_rate', 0))} dòng bị loại và "
        f"{pct(kpi.get('late_event_share', 0))} event đến muộn. Cần giám sát các tỷ lệ này "
        "theo ngày; nếu tăng đột biến, kiểm tra producer, schema và đồng bộ thời gian."
    )
    report.append(
        f"6. **Bot traffic:** bot chiếm {pct(kpi.get('bot_event_share', 0))} event sạch. "
        "Cần có bộ lọc bot ở tầng ingestion và tách bot khỏi mọi KPI kinh doanh."
    )
    report.append("")

    report.append("## 11. Giới hạn và hướng phát triển")
    report.append("")
    report.append(
        "- Dữ liệu là **synthetic** theo phân phối được thiết kế, dùng để chứng minh "
        "năng lực xử lý và tính đúng đắn của pipeline, không đại diện cho doanh nghiệp thật."
    )
    report.append(
        "- Pipeline chạy local mode. Có thể mở rộng sang Spark standalone/YARN/Kubernetes "
        "mà không đổi logic khi dữ liệu tăng lên hàng chục triệu event."
    )
    report.append(
        "- Có thể bổ sung Kafka + Structured Streaming để tính KPI gần thời gian thực, "
        "hoặc dashboard Superset/Grafana cho giai đoạn Presentation."
    )
    report.append(
        "- Các KPI như LTV, cohort retention, ROAS cần thêm dữ liệu chi phí marketing "
        "và lịch sử người dùng nhiều tháng."
    )
    report.append("")

    report.append("## 12. Tái lập kết quả")
    report.append("")
    report.append("```bash")
    report.append("# Build image")
    report.append("docker compose build pipeline")
    report.append("")
    report.append("# Chạy đầy đủ 1 triệu event")
    report.append("docker compose run --rm pipeline ./src/run_pipeline.sh --events 1000000")
    report.append("")
    report.append("# Hoặc dùng make")
    report.append("make full")
    report.append("```")
    report.append("")
    report.append(
        "Kết quả chi tiết nằm trong `data/analytics/` (CSV/JSON), biểu đồ trong "
        "`docs/figures/`, báo cáo này được sinh bởi `src/build_report.py`."
    )
    report.append("")

    report.append("## Phụ lục: file kết quả")
    report.append("")
    report.append(
        md_table(
            ["File", "Nội dung"],
            [
                ["quality_metrics.json", "Số dòng, lý do loại, tỷ lệ bot/failed/late"],
                ["kpi_summary.json", "KPI tổng quan"],
                ["funnel.csv", "Phễu theo phiên"],
                ["daily_metrics.csv", "Lưu lượng và doanh thu theo ngày"],
                ["hourly_metrics.csv", "Lưu lượng và doanh thu theo giờ"],
                ["revenue_by_*.csv", "GMV theo ngành hàng, thành phố, thiết bị, kênh, thanh toán"],
                ["top_products.csv", "Top sản phẩm theo GMV"],
                ["cart_abandonment_by_*.csv", "Bỏ giỏ theo thiết bị, thành phố, loại người dùng"],
                ["session_duration_distribution.csv", "Phân bố độ dài phiên"],
                ["late_events_by_day.csv", "Tỷ lệ event đến muộn theo ngày"],
            ],
        )
    )
    report.append("")

    args.out.parent.mkdir(parents=True, exist_ok=True)
    args.out.write_text("\n".join(report), encoding="utf-8")
    print(f"Wrote {args.out}")


if __name__ == "__main__":
    main()
