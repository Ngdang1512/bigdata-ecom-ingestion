#!/usr/bin/env bash
# End-to-end batch pipeline: generate -> clean -> KPI -> charts -> report.
#
# Usage:
#   ./src/run_pipeline.sh --events 1000000
#   ./src/run_pipeline.sh --events 20000 --days 7 --users 2000
#   ./src/run_pipeline.sh --skip-generate
set -euo pipefail

cd "$(dirname "$0")/.."

EVENTS="${EVENTS:-1000000}"
USERS="${USERS:-20000}"
PRODUCTS="${PRODUCTS:-2000}"
DAYS="${DAYS:-30}"
SEED="${SEED:-42}"
START_DATE="${START_DATE:-2026-11-01}"
DIRTY_RATE="${DIRTY_RATE:-0.02}"
DUPLICATE_RATE="${DUPLICATE_RATE:-0.005}"
LATE_RATE="${LATE_RATE:-0.02}"
FAILED_RATE="${FAILED_RATE:-0.05}"
SPARK_DRIVER_MEMORY="${SPARK_DRIVER_MEMORY:-3g}"
SPARK_SHUFFLE_PARTITIONS="${SPARK_SHUFFLE_PARTITIONS:-16}"

SKIP_GENERATE=0
SKIP_CLEAN=0
SKIP_KPI=0
SKIP_CHARTS=0
SKIP_REPORT=0

while [[ $# -gt 0 ]]; do
  case "$1" in
    --events) EVENTS="$2"; shift 2 ;;
    --users) USERS="$2"; shift 2 ;;
    --products) PRODUCTS="$2"; shift 2 ;;
    --days) DAYS="$2"; shift 2 ;;
    --seed) SEED="$2"; shift 2 ;;
    --start-date) START_DATE="$2"; shift 2 ;;
    --dirty-rate) DIRTY_RATE="$2"; shift 2 ;;
    --duplicate-rate) DUPLICATE_RATE="$2"; shift 2 ;;
    --late-rate) LATE_RATE="$2"; shift 2 ;;
    --failed-rate) FAILED_RATE="$2"; shift 2 ;;
    --skip-generate) SKIP_GENERATE=1; shift ;;
    --skip-clean) SKIP_CLEAN=1; shift ;;
    --skip-kpi) SKIP_KPI=1; shift ;;
    --skip-charts) SKIP_CHARTS=1; shift ;;
    --skip-report) SKIP_REPORT=1; shift ;;
    -h|--help)
      sed -n '2,9p' "$0" | sed 's/^# \{0,1\}//'
      exit 0
      ;;
    *) echo "Unknown argument: $1" >&2; exit 2 ;;
  esac
done

mkdir -p data/raw data/processed data/analytics data/sample docs/figures

PIPELINE_START=$(date +%s)
GENERATE_S=0
CLEAN_S=0
KPI_S=0
CHARTS_S=0
REPORT_S=0

if [[ "$SKIP_GENERATE" -eq 0 ]]; then
  echo "[1/5] Generating ${EVENTS} events..."
  STAGE_START=$(date +%s)
  rm -rf data/raw/events_raw
  python src/generate_events.py \
    --events "$EVENTS" \
    --users "$USERS" \
    --products "$PRODUCTS" \
    --days "$DAYS" \
    --seed "$SEED" \
    --start-date "$START_DATE" \
    --dirty-rate "$DIRTY_RATE" \
    --duplicate-rate "$DUPLICATE_RATE" \
    --late-rate "$LATE_RATE" \
    --failed-rate "$FAILED_RATE" \
    --format parquet \
    --out data/raw/events_raw \
    --sample-out data/sample/sample_events.json \
    --overwrite
  GENERATE_S=$(( $(date +%s) - STAGE_START ))
  echo "  -> ${GENERATE_S}s"
else
  echo "[1/5] Skip data generation"
fi

if [[ "$SKIP_CLEAN" -eq 0 ]]; then
  echo "[2/5] Cleaning and validating with Spark..."
  STAGE_START=$(date +%s)
  python src/spark_clean.py \
    --input data/raw/events_raw \
    --format parquet \
    --processed data/processed \
    --analytics data/analytics \
    --driver-memory "$SPARK_DRIVER_MEMORY" \
    --shuffle-partitions "$SPARK_SHUFFLE_PARTITIONS"
  CLEAN_S=$(( $(date +%s) - STAGE_START ))
  echo "  -> ${CLEAN_S}s"
else
  echo "[2/5] Skip cleaning"
fi

if [[ "$SKIP_KPI" -eq 0 ]]; then
  echo "[3/5] Computing business KPIs with Spark SQL..."
  STAGE_START=$(date +%s)
  python src/spark_kpi.py \
    --processed data/processed \
    --analytics data/analytics \
    --driver-memory "$SPARK_DRIVER_MEMORY" \
    --shuffle-partitions "$SPARK_SHUFFLE_PARTITIONS"
  KPI_S=$(( $(date +%s) - STAGE_START ))
  echo "  -> ${KPI_S}s"
else
  echo "[3/5] Skip KPI"
fi

if [[ "$SKIP_CHARTS" -eq 0 ]]; then
  echo "[4/5] Rendering charts..."
  STAGE_START=$(date +%s)
  python src/make_charts.py --analytics data/analytics --figures docs/figures
  CHARTS_S=$(( $(date +%s) - STAGE_START ))
  echo "  -> ${CHARTS_S}s"
else
  echo "[4/5] Skip charts"
fi

if [[ "$SKIP_REPORT" -eq 0 ]]; then
  echo "[5/5] Building Markdown report..."
  STAGE_START=$(date +%s)
  python src/build_report.py \
    --analytics data/analytics \
    --figures docs/figures \
    --out docs/ANALYTICS_RESULTS.md
  REPORT_S=$(( $(date +%s) - STAGE_START ))
  echo "  -> ${REPORT_S}s"
else
  echo "[5/5] Skip report"
fi

PIPELINE_END=$(date +%s)
TOTAL_S=$((PIPELINE_END - PIPELINE_START))

mkdir -p data/analytics
python - "$EVENTS" "$USERS" "$PRODUCTS" "$DAYS" "$SEED" "$START_DATE" \
  "$DIRTY_RATE" "$DUPLICATE_RATE" "$LATE_RATE" "$FAILED_RATE" \
  "$SPARK_DRIVER_MEMORY" "$SPARK_SHUFFLE_PARTITIONS" \
  "$GENERATE_S" "$CLEAN_S" "$KPI_S" "$CHARTS_S" "$REPORT_S" "$TOTAL_S" <<'PY'
import json
import sys
from datetime import datetime, timezone
from pathlib import Path

(
    events, users, products, days, seed, start_date,
    dirty_rate, duplicate_rate, late_rate, failed_rate,
    driver_memory, shuffle_partitions,
    generate_s, clean_s, kpi_s, charts_s, report_s, total_s,
) = sys.argv[1:]


def dir_size(path: str) -> int:
    root = Path(path)
    if not root.exists():
        return 0
    return sum(p.stat().st_size for p in root.rglob("*") if p.is_file())


run = {
    "finished_at_utc": datetime.now(timezone.utc).isoformat(timespec="seconds"),
    "config": {
        "events": int(events),
        "users": int(users),
        "products": int(products),
        "days": int(days),
        "seed": int(seed),
        "start_date": start_date,
        "dirty_rate": float(dirty_rate),
        "duplicate_rate": float(duplicate_rate),
        "late_rate": float(late_rate),
        "failed_rate": float(failed_rate),
        "spark_driver_memory": driver_memory,
        "spark_shuffle_partitions": int(shuffle_partitions),
    },
    "stage_seconds": {
        "generate": int(generate_s),
        "clean": int(clean_s),
        "kpi": int(kpi_s),
        "charts": int(charts_s),
        "report": int(report_s),
        "total": int(total_s),
    },
    "sizes_bytes": {
        "raw": dir_size("data/raw/events_raw"),
        "clean": dir_size("data/processed/events_clean"),
        "rejected": dir_size("data/processed/rejected"),
        "analytics": dir_size("data/analytics"),
        "figures": dir_size("docs/figures"),
    },
}

generation_stats = Path("data/raw/generation_stats.json")
if generation_stats.exists():
    stats = json.loads(generation_stats.read_text(encoding="utf-8"))
    run["generation"] = {
        "elapsed_s": stats.get("elapsed_s"),
        "events_per_second": stats.get("events_per_second"),
        "parts": stats.get("parts"),
    }

Path("data/analytics/pipeline_run.json").write_text(
    json.dumps(run, ensure_ascii=False, indent=2),
    encoding="utf-8",
)
PY

if [[ "$SKIP_REPORT" -eq 0 ]]; then
  # Render lai lan cuoi de bao cao kem thoi gian/kich thuoc cua chinh lan chay nay.
  python src/build_report.py \
    --analytics data/analytics \
    --figures docs/figures \
    --out docs/ANALYTICS_RESULTS.md >/dev/null
fi

echo "Pipeline finished in ${TOTAL_S}s."
echo "KPIs:   data/analytics/"
echo "Charts: docs/figures/"
echo "Report: docs/ANALYTICS_RESULTS.md"
echo "Run:    data/analytics/pipeline_run.json"
