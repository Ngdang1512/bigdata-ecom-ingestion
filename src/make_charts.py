"""Render report-ready charts from the Spark KPI outputs.

All charts are written as PNG files under ``docs/figures``.  The script only
depends on the CSV/JSON files produced by ``spark_kpi.py`` and
``spark_clean.py``; it never reads the raw events.
"""
from __future__ import annotations

import argparse
import json
from pathlib import Path
from typing import Optional

import matplotlib

matplotlib.use("Agg")

import matplotlib.pyplot as plt
import pandas as pd
from matplotlib.ticker import FuncFormatter

COLORS = {
    "navy": "#17324d",
    "blue": "#2f6f9f",
    "teal": "#2a9d8f",
    "green": "#43aa8b",
    "orange": "#f4a261",
    "red": "#e76f51",
    "yellow": "#e9c46a",
    "gray": "#8d99ae",
}
PALETTE = [
    COLORS["blue"],
    COLORS["teal"],
    COLORS["orange"],
    COLORS["green"],
    COLORS["yellow"],
    COLORS["red"],
    COLORS["gray"],
    COLORS["navy"],
]

plt.rcParams.update(
    {
        "figure.facecolor": "white",
        "axes.facecolor": "white",
        "axes.edgecolor": "#d9dee5",
        "axes.labelcolor": COLORS["navy"],
        "axes.titlecolor": COLORS["navy"],
        "axes.titlesize": 14,
        "axes.titleweight": "bold",
        "axes.labelsize": 10,
        "xtick.color": "#506070",
        "ytick.color": "#506070",
        "font.size": 10,
        "grid.color": "#e7ebf0",
        "grid.linewidth": 0.8,
        "legend.frameon": False,
    }
)


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--analytics", type=Path, default=Path("data/analytics"))
    parser.add_argument("--figures", type=Path, default=Path("docs/figures"))
    return parser.parse_args()


def read_csv(path: Path) -> Optional[pd.DataFrame]:
    if not path.exists():
        return None
    return pd.read_csv(path)


def read_json(path: Path) -> dict:
    if not path.exists():
        return {}
    return json.loads(path.read_text(encoding="utf-8"))


def fmt_int(value: float) -> str:
    try:
        return f"{int(round(float(value))):,}".replace(",", ".")
    except (TypeError, ValueError):
        return str(value)


def fmt_pct(value: float, digits: int = 1) -> str:
    try:
        return f"{float(value) * 100:.{digits}f}%"
    except (TypeError, ValueError):
        return str(value)


def vnd_axis(value: float, _position=None) -> str:
    if abs(value) >= 1_000_000_000:
        return f"{value / 1_000_000_000:.1f} tỷ"
    if abs(value) >= 1_000_000:
        return f"{value / 1_000_000:.0f} tr"
    if abs(value) >= 1_000:
        return f"{value / 1_000:.0f}k"
    return f"{value:.0f}"


def save(fig: plt.Figure, figures: Path, name: str) -> None:
    figures.mkdir(parents=True, exist_ok=True)
    path = figures / name
    fig.tight_layout()
    fig.savefig(path, dpi=160, bbox_inches="tight", facecolor="white")
    plt.close(fig)
    print(f"Wrote {path}")


def style_axes(ax: plt.Axes, grid_axis: str = "y") -> None:
    ax.spines["top"].set_visible(False)
    ax.spines["right"].set_visible(False)
    ax.grid(axis=grid_axis, alpha=0.8)
    ax.set_axisbelow(True)


def chart_funnel(analytics: Path, figures: Path) -> None:
    df = read_csv(analytics / "funnel.csv")
    if df is None:
        return
    labels = {
        "view_product": "Xem sản phẩm",
        "add_to_cart": "Thêm giỏ hàng",
        "checkout": "Checkout",
        "purchase_success": "Mua thành công",
    }
    df["label"] = df["step"].map(labels).fillna(df["step"])
    fig, ax = plt.subplots(figsize=(9, 5.2))
    bars = ax.bar(df["label"], df["sessions"], color=PALETTE[: len(df)], width=0.62)
    for bar, row in zip(bars, df.itertuples()):
        ax.text(
            bar.get_x() + bar.get_width() / 2,
            bar.get_height(),
            f"{fmt_int(row.sessions)}\n{fmt_pct(row.rate_from_view)} so với đầu",
            ha="center",
            va="bottom",
            fontsize=9,
        )
    ax.set_title("Phễu chuyển đổi theo phiên")
    ax.set_ylabel("Số phiên")
    ax.set_ylim(0, df["sessions"].max() * 1.22)
    ax.yaxis.set_major_formatter(FuncFormatter(lambda x, _: fmt_int(x)))
    style_axes(ax)
    save(fig, figures, "01_funnel.png")


def chart_daily(analytics: Path, figures: Path) -> None:
    df = read_csv(analytics / "daily_metrics.csv")
    if df is None or df.empty:
        return
    fig, ax1 = plt.subplots(figsize=(11, 5.2))
    x = range(len(df))
    ax1.bar(x, df["events"], color=COLORS["blue"], alpha=0.85, label="Số event")
    ax1.set_ylabel("Số event")
    ax1.yaxis.set_major_formatter(FuncFormatter(lambda v, _: fmt_int(v)))
    style_axes(ax1)

    ax2 = ax1.twinx()
    ax2.plot(x, df["gmv_vnd"], color=COLORS["orange"], linewidth=2.4, marker="o", markersize=3)
    ax2.set_ylabel("GMV (VND)")
    ax2.yaxis.set_major_formatter(FuncFormatter(vnd_axis))
    ax2.spines["top"].set_visible(False)

    step = max(1, len(df) // 12)
    ax1.set_xticks(list(x)[::step])
    ax1.set_xticklabels(df["dt"].astype(str).tolist()[::step], rotation=30, ha="right")
    ax1.set_title("Lưu lượng và doanh thu theo ngày")
    lines = [ax1.patches[0], ax2.lines[0]]
    ax1.legend(lines, ["Số event", "GMV"], loc="upper left")
    save(fig, figures, "02_daily_traffic_revenue.png")


def chart_hourly(analytics: Path, figures: Path) -> None:
    df = read_csv(analytics / "hourly_metrics.csv")
    if df is None or df.empty:
        return
    fig, ax1 = plt.subplots(figsize=(10, 5))
    ax1.bar(df["event_hour"], df["events"], color=COLORS["teal"], alpha=0.85, label="Số event")
    ax1.set_xlabel("Giờ trong ngày (UTC)")
    ax1.set_ylabel("Số event")
    ax1.set_xticks(range(0, 24, 2))
    ax1.yaxis.set_major_formatter(FuncFormatter(lambda v, _: fmt_int(v)))
    style_axes(ax1)

    ax2 = ax1.twinx()
    ax2.plot(
        df["event_hour"],
        df["gmv_vnd"],
        color=COLORS["red"],
        linewidth=2.2,
        marker="o",
        markersize=3,
        label="GMV",
    )
    ax2.set_ylabel("GMV (VND)")
    ax2.yaxis.set_major_formatter(FuncFormatter(vnd_axis))
    ax2.spines["top"].set_visible(False)
    ax1.set_title("Lưu lượng và doanh thu theo giờ")
    save(fig, figures, "03_hourly_traffic_revenue.png")


def _horizontal_revenue(
    df: pd.DataFrame,
    label_col: str,
    value_col: str,
    title: str,
    filename: str,
    figures: Path,
    top: int = 10,
) -> None:
    if df is None or df.empty:
        return
    data = df.sort_values(value_col, ascending=True).tail(top)
    fig, ax = plt.subplots(figsize=(9, max(4.2, 0.48 * len(data) + 1.6)))
    bars = ax.barh(data[label_col].astype(str), data[value_col], color=COLORS["blue"])
    total = float(df[value_col].sum()) or 1.0
    for bar, value in zip(bars, data[value_col]):
        ax.text(
            bar.get_width(),
            bar.get_y() + bar.get_height() / 2,
            f" {fmt_pct(value / total)}",
            va="center",
            fontsize=9,
        )
    ax.set_title(title)
    ax.set_xlabel("GMV (VND)")
    ax.xaxis.set_major_formatter(FuncFormatter(vnd_axis))
    style_axes(ax, grid_axis="x")
    save(fig, figures, filename)


def chart_revenue_dimensions(analytics: Path, figures: Path) -> None:
    category = read_csv(analytics / "revenue_by_category.csv")
    if category is not None:
        _horizontal_revenue(
            category,
            "category",
            "gmv_vnd",
            "GMV theo ngành hàng",
            "04_revenue_by_category.png",
            figures,
        )
    city = read_csv(analytics / "revenue_by_city.csv")
    if city is not None:
        _horizontal_revenue(
            city,
            "city",
            "gmv_vnd",
            "GMV theo thành phố",
            "05_revenue_by_city.png",
            figures,
        )
    referrer = read_csv(analytics / "revenue_by_referrer.csv")
    if referrer is not None:
        _horizontal_revenue(
            referrer,
            "referrer",
            "gmv_vnd",
            "GMV theo nguồn truy cập",
            "06_revenue_by_referrer.png",
            figures,
        )


def chart_device(analytics: Path, figures: Path) -> None:
    revenue = read_csv(analytics / "revenue_by_device.csv")
    conversion = read_csv(analytics / "conversion_by_device.csv")
    if revenue is None and conversion is None:
        return
    fig, axes = plt.subplots(1, 2, figsize=(11, 4.6))

    if revenue is not None and not revenue.empty:
        ax = axes[0]
        bars = ax.bar(revenue["device"], revenue["gmv_vnd"], color=PALETTE[: len(revenue)])
        total = revenue["gmv_vnd"].sum() or 1
        for bar, value in zip(bars, revenue["gmv_vnd"]):
            ax.text(
                bar.get_x() + bar.get_width() / 2,
                bar.get_height(),
                fmt_pct(value / total),
                ha="center",
                va="bottom",
                fontsize=9,
            )
            ax.set_ylim(0, revenue["gmv_vnd"].max() * 1.18)
        ax.set_title("GMV theo thiết bị")
        ax.set_ylabel("GMV (VND)")
        ax.yaxis.set_major_formatter(FuncFormatter(vnd_axis))
        style_axes(ax)
    else:
        axes[0].set_visible(False)

    if conversion is not None and not conversion.empty:
        ax = axes[1]
        bars = ax.bar(
            conversion["device"],
            conversion["conversion_rate"],
            color=PALETTE[: len(conversion)],
        )
        for bar, value in zip(bars, conversion["conversion_rate"]):
            ax.text(
                bar.get_x() + bar.get_width() / 2,
                bar.get_height(),
                fmt_pct(value),
                ha="center",
                va="bottom",
                fontsize=9,
            )
        ax.set_title("Tỷ lệ chuyển đổi theo thiết bị")
        ax.set_ylabel("Tỷ lệ chuyển đổi")
        ax.yaxis.set_major_formatter(FuncFormatter(lambda v, _: f"{v * 100:.1f}%"))
        ax.set_ylim(0, conversion["conversion_rate"].max() * 1.2)
        style_axes(ax)

    save(fig, figures, "07_device_performance.png")


def chart_abandonment(analytics: Path, figures: Path) -> None:
    frames = {
        "Thiết bị": read_csv(analytics / "cart_abandonment_by_device.csv"),
        "Loại người dùng": read_csv(analytics / "cart_abandonment_by_user_type.csv"),
    }
    available = [(title, df) for title, df in frames.items() if df is not None and not df.empty]
    if not available:
        return
    fig, axes = plt.subplots(1, len(available), figsize=(5.6 * len(available), 4.4))
    if len(available) == 1:
        axes = [axes]
    for ax, (title, df) in zip(axes, available):
        label_col = df.columns[0]
        bars = ax.bar(
            df[label_col].astype(str),
            df["abandonment_rate"],
            color=COLORS["orange"],
        )
        for bar, value in zip(bars, df["abandonment_rate"]):
            ax.text(
                bar.get_x() + bar.get_width() / 2,
                bar.get_height(),
                fmt_pct(value),
                ha="center",
                va="bottom",
                fontsize=9,
            )
        ax.set_title(f"Tỷ lệ bỏ giỏ theo {title.lower()}")
        ax.set_ylabel("Tỷ lệ bỏ giỏ")
        ax.set_ylim(0, min(1.0, df["abandonment_rate"].max() * 1.22))
        ax.yaxis.set_major_formatter(FuncFormatter(lambda v, _: f"{v * 100:.0f}%"))
        style_axes(ax)
    save(fig, figures, "08_cart_abandonment.png")


def chart_session_duration(analytics: Path, figures: Path) -> None:
    df = read_csv(analytics / "session_duration_distribution.csv")
    if df is None or df.empty:
        return
    labels = {"<1m": "< 1 phút", "1-5m": "1–5 phút", "5-15m": "5–15 phút", ">=15m": "≥ 15 phút"}
    df["label"] = df["bucket"].map(labels).fillna(df["bucket"])
    total = df["count"].sum() or 1
    fig, ax = plt.subplots(figsize=(8, 4.5))
    bars = ax.bar(df["label"], df["count"], color=PALETTE[: len(df)])
    for bar, value in zip(bars, df["count"]):
        ax.text(
            bar.get_x() + bar.get_width() / 2,
            bar.get_height(),
            f"{fmt_int(value)}\n({fmt_pct(value / total)})",
            ha="center",
            va="bottom",
            fontsize=9,
        )
    ax.set_title("Phân bố độ dài phiên")
    ax.set_ylabel("Số phiên")
    ax.set_ylim(0, df["count"].max() * 1.2)
    ax.yaxis.set_major_formatter(FuncFormatter(lambda v, _: fmt_int(v)))
    style_axes(ax)
    save(fig, figures, "09_session_duration.png")


def chart_top_products(analytics: Path, figures: Path) -> None:
    df = read_csv(analytics / "top_products.csv")
    if df is None or df.empty:
        return
    data = df.sort_values("gmv_vnd", ascending=True).tail(15)
    fig, ax = plt.subplots(figsize=(9, 5.8))
    bars = ax.barh(data["product_id"], data["gmv_vnd"], color=COLORS["teal"])
    for bar, value, units in zip(bars, data["gmv_vnd"], data["units"]):
        ax.text(
            bar.get_width(),
            bar.get_y() + bar.get_height() / 2,
            f" {fmt_int(units)} SP",
            va="center",
            fontsize=8,
        )
    ax.set_title("Top sản phẩm theo GMV")
    ax.set_xlabel("GMV (VND)")
    ax.xaxis.set_major_formatter(FuncFormatter(vnd_axis))
    style_axes(ax, grid_axis="x")
    save(fig, figures, "10_top_products.png")


def chart_quality(analytics: Path, figures: Path) -> None:
    metrics = read_json(analytics / "quality_metrics.json")
    if not metrics:
        return

    fig, axes = plt.subplots(1, 2, figsize=(12, 4.8))
    stages = [
        ("Raw", metrics.get("raw_rows", 0)),
        ("Sau dedup", metrics.get("deduplicated_rows", 0)),
        ("Hợp lệ", metrics.get("clean_rows", 0)),
        ("Bị loại", metrics.get("rejected_rows", 0)),
    ]
    labels = [s[0] for s in stages]
    values = [s[1] for s in stages]
    bars = axes[0].bar(labels, values, color=[COLORS["gray"], COLORS["blue"], COLORS["green"], COLORS["red"]])
    for bar, value in zip(bars, values):
        axes[0].text(
            bar.get_x() + bar.get_width() / 2,
            bar.get_height(),
            fmt_int(value),
            ha="center",
            va="bottom",
            fontsize=9,
        )
    axes[0].set_title("Số dòng qua từng bước làm sạch")
    axes[0].set_ylabel("Số dòng")
    axes[0].yaxis.set_major_formatter(FuncFormatter(lambda v, _: fmt_int(v)))
    axes[0].set_ylim(0, max(values or [1]) * 1.18)
    style_axes(axes[0])

    reasons = metrics.get("rejection_by_reason", {})
    if reasons:
        series = pd.Series(reasons).sort_values(ascending=True)
        bars = axes[1].barh(series.index, series.values, color=COLORS["red"])
        for bar, value in zip(bars, series.values):
            axes[1].text(
                bar.get_width(),
                bar.get_y() + bar.get_height() / 2,
                f" {fmt_int(value)}",
                va="center",
                fontsize=8,
            )
        axes[1].set_title("Số dòng bị loại theo lý do")
        axes[1].set_xlabel("Số dòng")
        axes[1].xaxis.set_major_formatter(FuncFormatter(lambda v, _: fmt_int(v)))
        style_axes(axes[1], grid_axis="x")
    else:
        axes[1].set_visible(False)

    save(fig, figures, "11_data_quality.png")


def chart_quality_impact(analytics: Path, figures: Path) -> None:
    impact = read_csv(analytics / "quality_impact.csv")
    if impact is None or impact.empty:
        return
    mapping = {
        "bot_event_share": "Bot",
        "failed_event_share": "Failed event",
        "late_event_share": "Late event",
    }
    data = impact[impact["metric"].isin(mapping)].copy()
    if data.empty:
        return
    data["label"] = data["metric"].map(mapping)
    data["share"] = data["value"].astype(float)
    fig, ax = plt.subplots(figsize=(7.2, 4.4))
    bars = ax.bar(data["label"], data["share"], color=[COLORS["red"], COLORS["orange"], COLORS["yellow"]])
    for bar, value in zip(bars, data["share"]):
        ax.text(
            bar.get_x() + bar.get_width() / 2,
            bar.get_height(),
            fmt_pct(value),
            ha="center",
            va="bottom",
            fontsize=10,
        )
    ax.set_title("Tỷ trọng event cần chú ý trong dữ liệu sạch")
    ax.set_ylabel("Tỷ trọng trên tổng event sạch")
    ax.set_ylim(0, max(0.01, data["share"].max() * 1.25))
    ax.yaxis.set_major_formatter(FuncFormatter(lambda v, _: f"{v * 100:.0f}%"))
    style_axes(ax)
    save(fig, figures, "12_quality_impact.png")


def chart_late(analytics: Path, figures: Path) -> None:
    df = read_csv(analytics / "late_events_by_day.csv")
    if df is None or df.empty:
        return
    fig, ax = plt.subplots(figsize=(10, 4.5))
    ax.plot(df["dt"].astype(str), df["late_rate"], color=COLORS["orange"], linewidth=2.2, marker="o", markersize=3)
    ax.set_title("Tỷ lệ event đến muộn theo ngày")
    ax.set_ylabel("Tỷ lệ event đến muộn")
    ax.yaxis.set_major_formatter(FuncFormatter(lambda v, _: f"{v * 100:.1f}%"))
    step = max(1, len(df) // 12)
    ax.set_xticks(range(0, len(df), step))
    ax.set_xticklabels(df["dt"].astype(str).tolist()[::step], rotation=30, ha="right")
    style_axes(ax)
    save(fig, figures, "13_late_events_by_day.png")


def chart_payment(analytics: Path, figures: Path) -> None:
    df = read_csv(analytics / "revenue_by_payment_method.csv")
    if df is None or df.empty:
        return
    fig, ax = plt.subplots(figsize=(8, 4.5))
    bars = ax.bar(df["payment_method"], df["gmv_vnd"], color=PALETTE[: len(df)])
    total = df["gmv_vnd"].sum() or 1
    for bar, value, orders in zip(bars, df["gmv_vnd"], df["orders"]):
        ax.text(
            bar.get_x() + bar.get_width() / 2,
            bar.get_height(),
            f"{fmt_pct(value / total)}\n{fmt_int(orders)} đơn",
            ha="center",
            va="bottom",
            fontsize=8,
        )
    ax.set_title("GMV theo phương thức thanh toán")
    ax.set_ylabel("GMV (VND)")
    ax.set_ylim(0, df["gmv_vnd"].max() * 1.25)
    ax.yaxis.set_major_formatter(FuncFormatter(vnd_axis))
    style_axes(ax)
    save(fig, figures, "14_payment_methods.png")


def main() -> None:
    args = parse_args()
    args.figures.mkdir(parents=True, exist_ok=True)
    chart_funnel(args.analytics, args.figures)
    chart_daily(args.analytics, args.figures)
    chart_hourly(args.analytics, args.figures)
    chart_revenue_dimensions(args.analytics, args.figures)
    chart_device(args.analytics, args.figures)
    chart_abandonment(args.analytics, args.figures)
    chart_session_duration(args.analytics, args.figures)
    chart_top_products(args.analytics, args.figures)
    chart_quality(args.analytics, args.figures)
    chart_quality_impact(args.analytics, args.figures)
    chart_late(args.analytics, args.figures)
    chart_payment(args.analytics, args.figures)


if __name__ == "__main__":
    main()
