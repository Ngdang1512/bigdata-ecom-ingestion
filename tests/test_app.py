from pathlib import Path

import pytest

pytest.importorskip("streamlit")

from streamlit.testing.v1 import AppTest  # noqa: E402


def test_ui_renders_without_exception() -> None:
    app = AppTest.from_file("src/app.py", default_timeout=60)
    app.run()

    assert not app.exception

    if Path("data/analytics/kpi_summary.json").exists():
        labels = [metric.label for metric in app.metric]
        assert "GMV" in labels
        assert "Đơn hàng" in labels
