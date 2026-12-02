"""Streamlit UI để xem KPI của pipeline Processing → Analytics.

UI chỉ đọc các file đã sinh trong ``data/analytics`` và ``docs/figures``.
Nó không chạy lại Spark và không nằm trong critical path của pipeline.
"""
from __future__ import annotations

import json
import os
import re
from pathlib import Path
from typing import Any, Iterable

import pandas as pd
import streamlit as st

ANALYTICS_DIR = Path(os.environ.get("ANALYTICS_DIR", "data/analytics"))
FIGURES_DIR = Path(os.environ.get("FIGURES_DIR", "docs/figures"))
REPORT_PATH = Path(os.environ.get("REPORT_PATH", "docs/ANALYTICS_RESULTS.md"))

st.set_page_config(
    page_title="E-commerce Analytics",
    page_icon="📊",
    layout="wide",
    initial_sidebar_state="expanded",
)

st.markdown(
    """
    <style>
    .block-container { padding-top: 1.5rem; padding-bottom: 3rem; }
    [data-testid="stMetric"] {
        background: #ffffff;
        border: 1px solid #e6ebf2;
        padding: 0.9rem 1rem;
        border-radius: 0.8rem;
        box-shadow: 0 1px 2px rgba(16, 24, 40, 0.04);
    }
    [data-testid="stMetricLabel"] { color: #667085; }
    [data-testid="stMetricValue"] { color: #17324d; }
    </style>
    """,
    unsafe_allow_html=True,
)


@st.cache_data(show_spinner=False)
def load_json(name: str) -> dict[str, Any]:
    path = ANALYTICS_DIR / name
    if not path.exists():
        return {}
    try:
        return json.loads(path.read_text(encoding="utf-8"))
    except (OSError, json.JSONDecodeError):
        return {}


@st.cache_data(show_spinner=False)
def load_csv(name: str) -> pd.DataFrame | None:
    path = ANALYTICS_DIR / name
    if not path.exists():
        return None
    try:
        return pd.read_csv(path)
    except (
        OSError,
        UnicodeDecodeError,
        pd.errors.ParserError,
        pd.errors.EmptyDataError,
    ):
        return None


@st.cache_data(show_spinner=False)
def load_text(path: Path) -> str:
    if not path.exists():
        return ""
    try:
        return path.read_text(encoding="utf-8")
    except OSError:
        return ""


def n(value: Any) -> str:
    try:
        return f"{int(round(float(value))):,}".replace(",", ".")
    except (TypeError, ValueError):
        return "—"


def vnd(value: Any) -> str:
    try:
        return f"{float(value):,.0f}".replace(",", ".") + " ₫"
    except (TypeError, ValueError):
        return "—"


def pct(value: Any, digits: int = 1) -> str:
    try:
        return f"{float(value) * 100:.{digits}f}%"
    except (TypeError, ValueError):
        return "—"


def bytes_h(value: Any) -> str:
    try:
        size = float(value)
    except (TypeError, ValueError):
        return "—"
    for unit in ("B", "KB", "MB", "GB"):
        if size < 1024 or unit == "GB":
            return f"{size:.1f} {unit}" if unit != "B" else f"{int(size)} B"
        size /= 1024
    return f"{size:.1f} GB"


def show_table(
    df: pd.DataFrame | None,
    money: Iterable[str] = (),
    rates: Iterable[str] = (),
    height: int | None = None,
) -> None:
    if df is None or df.empty:
        st.info("Không có dữ liệu cho mục này.")
        return
    view = df.copy()
    for column in money:
        if column in view.columns:
            view[column] = view[column].map(vnd)
    for column in rates:
        if column in view.columns:
            view[column] = view[column].map(lambda value: pct(value, 2))
    st.dataframe(view, use_container_width=True, hide_index=True, height=height)


def show_figure(filename: str, caption: str) -> None:
    path = FIGURES_DIR / filename
    if path.exists():
        st.image(str(path), caption=caption)
    else:
        st.caption(f"Thiếu biểu đồ `{filename}`.")


def step_label(step: str) -> str:
    return {
        "view_product": "Xem sản phẩm",
        "add_to_cart": "Thêm giỏ hàng",
        "checkout": "Checkout",
        "purchase_success": "Mua thành công",
    }.get(step, step)


def main() -> None:
    kpi = load_json("kpi_summary.json")
    quality = load_json("quality_metrics.json")
    run = load_json("pipeline_run.json")
    report_text = load_text(REPORT_PATH)

    with st.sidebar:
        st.title("📊 E-commerce")
        st.caption("PySpark · Processing → Analytics")
        if st.button("🔄 Làm mới dữ liệu", use_container_width=True):
            st.cache_data.clear()
            st.rerun()

        st.divider()
        st.markdown("**Nguồn dữ liệu**")
        st.code(str(ANALYTICS_DIR), language=None)
        if run:
            stage = run.get("stage_seconds", {})
            st.caption(f"Lần chạy: {run.get('finished_at_utc', '?')}")
            st.caption(f"Tổng thời gian: {stage.get('total', '?')} giây")
            st.caption(f"Tổng pipeline: {n(kpi.get('clean_events', 0))} event sạch")
        st.divider()
        st.caption(
            "UI chỉ đọc file KPI. Chạy `make full` để sinh lại dữ liệu, "
            "sau đó bấm **Làm mới dữ liệu**."
        )

        if report_text:
            st.download_button(
                "⬇️ Tải báo cáo Markdown",
                data=report_text,
                file_name="ANALYTICS_RESULTS.md",
                mime="text/markdown",
                use_container_width=True,
            )

    if not kpi:
        st.error(
            "Chưa có `data/analytics/kpi_summary.json`. Hãy chạy pipeline trước:"
        )
        st.code("make full", language="bash")
        st.stop()

    st.title("Phân tích hành vi thương mại điện tử")
    st.caption(
        f"Dữ liệu {kpi.get('date_min', '?')} → {kpi.get('date_max', '?')} · "
        f"{n(kpi.get('clean_events', 0))} event sạch · "
        f"{n(kpi.get('orders', 0))} đơn hàng thành công"
    )

    first_row = st.columns(4)
    first_row[0].metric("GMV", vnd(kpi.get("gmv_vnd", 0)))
    first_row[1].metric("Đơn hàng", n(kpi.get("orders", 0)))
    first_row[2].metric("AOV", vnd(kpi.get("aov_vnd", 0)))
    first_row[3].metric("Tỷ lệ chuyển đổi", pct(kpi.get("conversion_rate", 0)))

    second_row = st.columns(5)
    second_row[0].metric("Người dùng", n(kpi.get("users", 0)))
    second_row[1].metric("Phiên", n(kpi.get("sessions", 0)))
    second_row[2].metric("Bỏ giỏ", pct(kpi.get("cart_abandonment_rate", 0)))
    second_row[3].metric("Mua lại", pct(kpi.get("repeat_purchase_rate", 0)))
    second_row[4].metric("Event bot", pct(kpi.get("bot_event_share", 0)))

    overview, revenue, behavior, quality_tab, charts, report_tab = st.tabs(
        ["Tổng quan", "Doanh thu", "Hành vi", "Chất lượng", "Biểu đồ", "Báo cáo"]
    )

    with overview:
        st.subheader("Phễu chuyển đổi theo phiên")
        funnel = load_csv("funnel.csv")
        if funnel is not None and not funnel.empty:
            funnel = funnel.copy()
            funnel["step"] = funnel["step"].map(step_label)
            left, right = st.columns([1.05, 1])
            with left:
                show_table(
                    funnel,
                    rates=["rate_from_previous", "rate_from_view"],
                )
            with right:
                st.bar_chart(funnel, x="step", y="sessions")
        show_figure("01_funnel.png", "Phễu chuyển đổi theo phiên")

        st.subheader("Lưu lượng và doanh thu theo ngày")
        daily = load_csv("daily_metrics.csv")
        if daily is not None and not daily.empty:
            daily = daily.copy()
            daily["dt"] = pd.to_datetime(daily["dt"])
            left, right = st.columns(2)
            with left:
                st.caption("GMV theo ngày")
                st.line_chart(daily, x="dt", y="gmv_vnd")
            with right:
                st.caption("Số event theo ngày")
                st.bar_chart(daily, x="dt", y="events")
            show_table(daily.tail(10), money=["gmv_vnd"])
        show_figure("02_daily_traffic_revenue.png", "Lưu lượng và GMV theo ngày")

        st.subheader("Hiệu năng lần chạy")
        if run:
            stage = run.get("stage_seconds", {})
            sizes = run.get("sizes_bytes", {})
            generation = run.get("generation", {})
            performance = pd.DataFrame(
                [
                    ["Generate", stage.get("generate", 0), f"{n(generation.get('events_per_second', 0))} event/giây"],
                    ["Spark clean", stage.get("clean", 0), "Dedup + validate + Parquet"],
                    ["Spark KPI", stage.get("kpi", 0), "Spark SQL"],
                    ["Charts", stage.get("charts", 0), "14 biểu đồ"],
                    ["Report", stage.get("report", 0), "Markdown"],
                    ["Tổng", stage.get("total", 0), "Toàn bộ pipeline"],
                ],
                columns=["Stage", "Giây", "Ghi chú"],
            )
            show_table(performance)
            size_table = pd.DataFrame(
                [
                    ["Raw Parquet", bytes_h(sizes.get("raw", 0))],
                    ["Clean Parquet", bytes_h(sizes.get("clean", 0))],
                    ["Rejected Parquet", bytes_h(sizes.get("rejected", 0))],
                    ["KPI CSV/JSON", bytes_h(sizes.get("analytics", 0))],
                    ["Figures", bytes_h(sizes.get("figures", 0))],
                ],
                columns=["Dataset", "Kích thước"],
            )
            show_table(size_table)
        else:
            st.info("Chưa có `pipeline_run.json`.")

    with revenue:
        categories = load_csv("revenue_by_category.csv")
        st.subheader("GMV theo ngành hàng")
        left, right = st.columns([1.1, 1])
        with left:
            show_table(categories, money=["gmv_vnd"], rates=["gmv_share"])
        with right:
            show_figure("04_revenue_by_category.png", "GMV theo ngành hàng")

        cities = load_csv("revenue_by_city.csv")
        st.subheader("GMV theo thành phố")
        left, right = st.columns([1.1, 1])
        with left:
            show_table(cities, money=["gmv_vnd"], rates=["gmv_share"])
        with right:
            show_figure("05_revenue_by_city.png", "GMV theo thành phố")

        referrers = load_csv("revenue_by_referrer.csv")
        st.subheader("GMV theo nguồn truy cập")
        left, right = st.columns([1.1, 1])
        with left:
            show_table(referrers, money=["gmv_vnd"], rates=["gmv_share"])
        with right:
            show_figure("06_revenue_by_referrer.png", "GMV theo nguồn truy cập")

        st.subheader("Thiết bị và thanh toán")
        left, right = st.columns(2)
        with left:
            show_table(
                load_csv("revenue_by_device.csv"),
                money=["gmv_vnd"],
                rates=["gmv_share"],
            )
            show_figure("07_device_performance.png", "Hiệu quả theo thiết bị")
        with right:
            show_table(
                load_csv("revenue_by_payment_method.csv"),
                money=["gmv_vnd"],
                rates=["gmv_share"],
            )
            show_figure("14_payment_methods.png", "GMV theo phương thức thanh toán")

        st.subheader("Top sản phẩm theo GMV")
        show_table(load_csv("top_products.csv"), money=["gmv_vnd"])
        show_figure("10_top_products.png", "Top sản phẩm theo GMV")

    with behavior:
        st.subheader("Chuyển đổi theo thiết bị và loại người dùng")
        left, right = st.columns(2)
        with left:
            show_table(
                load_csv("conversion_by_device.csv"),
                rates=["conversion_rate"],
            )
        with right:
            show_table(
                load_csv("conversion_by_user_type.csv"),
                rates=["conversion_rate"],
            )

        st.subheader("Bỏ giỏ hàng")
        left, right = st.columns(2)
        with left:
            show_table(
                load_csv("cart_abandonment_by_device.csv"),
                rates=["abandonment_rate"],
            )
        with right:
            show_table(
                load_csv("cart_abandonment_by_user_type.csv"),
                rates=["abandonment_rate"],
            )
        show_figure("08_cart_abandonment.png", "Tỷ lệ bỏ giỏ")

        st.subheader("Độ dài phiên")
        durations = load_csv("session_duration_distribution.csv")
        if durations is not None and not durations.empty:
            total = float(durations["count"].sum()) or 1.0
            durations = durations.copy()
            durations["share"] = durations["count"] / total
            show_table(durations, rates=["share"])
            st.bar_chart(durations, x="bucket", y="count")
        show_figure("09_session_duration.png", "Phân bố độ dài phiên")

    with quality_tab:
        st.subheader("Tổng quan chất lượng dữ liệu")
        quality_rows = pd.DataFrame(
            [
                ["Tổng dòng thô", n(quality.get("raw_rows", 0))],
                ["Dòng trùng bị loại", n(quality.get("duplicate_rows_removed", 0))],
                ["Sau dedup", n(quality.get("deduplicated_rows", 0))],
                ["Dòng bị loại", n(quality.get("rejected_rows", 0))],
                ["Dòng sạch", n(quality.get("clean_rows", 0))],
                ["Tỷ lệ loại", pct(quality.get("rejection_rate", 0), 2)],
                ["Tỷ lệ trùng", pct(quality.get("duplicate_rate", 0), 2)],
                ["Người dùng phân biệt", n(quality.get("distinct_users", 0))],
                ["Phiên phân biệt", n(quality.get("distinct_sessions", 0))],
                ["Đơn hàng phân biệt", n(quality.get("distinct_orders", 0))],
                ["Độ trễ ingestion TB", f"{n(quality.get('avg_ingestion_delay_ms', 0))} ms"],
            ],
            columns=["Chỉ số", "Giá trị"],
        )
        show_table(quality_rows)

        reasons = quality.get("rejection_by_reason", {})
        if reasons:
            st.subheader("Lý do loại dòng")
            reason_df = pd.DataFrame(
                sorted(reasons.items(), key=lambda item: item[1], reverse=True),
                columns=["Lý do", "Số dòng"],
            )
            st.bar_chart(reason_df, x="Lý do", y="Số dòng")
            show_table(reason_df)

        st.subheader("Tác động bot, failed và late")
        impact = load_csv("quality_impact.csv")
        show_table(impact)
        show_figure("11_data_quality.png", "Tổng quan làm sạch dữ liệu")
        show_figure("12_quality_impact.png", "Tỷ trọng event cần chú ý")
        show_figure("13_late_events_by_day.png", "Tỷ lệ event đến muộn theo ngày")

    with charts:
        st.subheader("Toàn bộ biểu đồ")
        figure_items = [
            ("01_funnel.png", "01. Phễu chuyển đổi"),
            ("02_daily_traffic_revenue.png", "02. Lưu lượng và GMV theo ngày"),
            ("03_hourly_traffic_revenue.png", "03. Lưu lượng và GMV theo giờ"),
            ("04_revenue_by_category.png", "04. GMV theo ngành hàng"),
            ("05_revenue_by_city.png", "05. GMV theo thành phố"),
            ("06_revenue_by_referrer.png", "06. GMV theo nguồn truy cập"),
            ("07_device_performance.png", "07. Hiệu quả theo thiết bị"),
            ("08_cart_abandonment.png", "08. Tỷ lệ bỏ giỏ"),
            ("09_session_duration.png", "09. Phân bố độ dài phiên"),
            ("10_top_products.png", "10. Top sản phẩm theo GMV"),
            ("11_data_quality.png", "11. Tổng quan làm sạch dữ liệu"),
            ("12_quality_impact.png", "12. Tỷ trọng event cần chú ý"),
            ("13_late_events_by_day.png", "13. Tỷ lệ event đến muộn"),
            ("14_payment_methods.png", "14. GMV theo phương thức thanh toán"),
        ]
        for index in range(0, len(figure_items), 2):
            columns = st.columns(2)
            for column, (filename, caption) in zip(columns, figure_items[index:index + 2]):
                with column:
                    show_figure(filename, caption)

    with report_tab:
        if report_text:
            # Bỏ ảnh Markdown vì ảnh đã có ở tab Biểu đồ; tránh link tương đối bị hỏng.
            report_without_images = re.sub(r"!\[[^\]]*\]\([^)]+\)\s*", "", report_text)
            st.markdown(report_without_images)
        else:
            st.info(f"Chưa có báo cáo tại `{REPORT_PATH}`.")


if __name__ == "__main__":
    main()
