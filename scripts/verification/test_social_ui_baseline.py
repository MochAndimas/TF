"""Compare social dashboard output with synthetic pre-refactor snapshots."""

import json
from datetime import date
from pathlib import Path

import pytest
from streamlit.testing.v1 import AppTest


FIXTURES = Path(__file__).parent / "fixtures"
PLATFORMS = ("instagram", "facebook", "tiktok", "youtube")


def render_page(platform, mode, comparison=False):
    if platform == "instagram":
        fixture = json.loads((FIXTURES / "api_contract_baseline.json").read_text(encoding="utf-8"))["instagram"]["body"]
        payload = fixture["data"]
    else:
        fixture = json.loads((FIXTURES / "social_contract_baseline.json").read_text(encoding="utf-8"))
        payload = fixture[f"{platform}_{'empty' if mode == 'empty' else 'current'}"]
    if mode == "empty" and platform == "instagram":
        # The current UI accepts empty rows while retaining the summary shape.
        payload = {**payload, "daily_rows": [], "media_daily_rows": [], "media_rows": [], "hashtag_rows": []}
        payload["best_time"] = {**payload.get("best_time", {}), "rows": []}
    source = '''
import asyncio
import importlib
import json
from datetime import date
from types import SimpleNamespace
from unittest.mock import patch
import streamlit as st
from streamlit_app.functions import chart_comparison

page = importlib.import_module("streamlit_app.page." + PLATFORM)
st.session_state["access_token"] = "synthetic"
async def fetch(**kwargs):
    if MODE == "error":
        st.error("Synthetic analytics error")
        return None
    return {"data": json.loads(PAYLOAD)}
async def compare_fetch(**kwargs):
    return SimpleNamespace(ok=True, data=json.loads(PAYLOAD), message=None)
with patch.object(page, "fetch_legacy_socmed_payload", fetch), \
     patch.object(chart_comparison, "fetch_api_result", compare_fetch), \
     patch.object(page, "_render_filters", return_value=(date(2026, 11, 2), date(2026, 11, 2))) if COMPARISON else patch.object(page, "fetch_legacy_socmed_payload", fetch):
    asyncio.run(getattr(page, "show_" + PLATFORM + "_page")("synthetic"))
'''.replace("PLATFORM", repr(platform)).replace("MODE", repr(mode)).replace("PAYLOAD", repr(json.dumps(payload))).replace("COMPARISON", repr(comparison))
    app = AppTest.from_string(source, default_timeout=60).run()
    assert not app.exception
    if comparison:
        assert app.toggle
        app.toggle[0].set_value(True).run()
        assert not app.exception
    return app


def ui_snapshot(app):
    return {
        "element_order": [[item.type, getattr(item, "key", None)] for item in app.main],
        "markdown": [item.value for item in app.markdown],
        "metrics": [[item.label, item.value, item.delta] for item in app.metric],
        "selectboxes": [[item.label, item.options, item.value, item.key] for item in app.selectbox],
        "segmented_controls": [[item.label, item.options, item.value, item.key] for item in app.get("segmented_control")],
        "info": [item.value for item in app.info],
        "warning": [item.value for item in app.warning],
        "error": [item.value for item in app.error],
        "charts": [json.loads(item.proto.spec) for item in app.get("plotly_chart")],
        "tables": [json.loads(item.value.to_json(orient="split", date_format="iso")) for item in app.dataframe],
    }


@pytest.mark.parametrize("platform", PLATFORMS)
@pytest.mark.parametrize("mode", ("data", "empty", "error"))
def test_social_page_matches_pre_refactor_baseline(platform, mode):
    expected = json.loads((FIXTURES / f"{platform}_ui_{mode}_baseline.json").read_text(encoding="utf-8"))
    assert ui_snapshot(render_page(platform, mode)) == expected


@pytest.mark.parametrize("platform", PLATFORMS)
def test_social_page_comparison_matches_pre_refactor_baseline(platform):
    expected = json.loads((FIXTURES / f"{platform}_ui_comparison_baseline.json").read_text(encoding="utf-8"))
    app = render_page(platform, "data", comparison=True)
    assert app.toggle[0].value is True
    assert ui_snapshot(app) == expected


@pytest.mark.parametrize("platform", ["facebook", "tiktok", "youtube"])
def test_custom_date_filter_updates_cached_range(platform):
    app = render_page(platform, "data")
    app.selectbox(key=f"{platform}_analytics_period").set_value("Custom Range").run()
    assert not app.exception
    start, end = date(2026, 11, 1), date(2026, 11, 2)
    app.date_input(key=f"{platform}_analytics_date_range").set_value((start, end)).run()
    assert not app.exception
    assert app.session_state[f"{platform}_analytics_range"][:2] == (start, end)
    assert app.session_state[f"{platform}_analytics_period"] == "Custom Range"


def test_tiktok_snapshot_and_duration_format():
    from streamlit_app.page import tiktok

    payload = json.loads((FIXTURES / "social_contract_baseline.json").read_text(encoding="utf-8"))["tiktok_with_previous"]
    frame = tiktok._daily_dataframe(payload["daily_rows"])
    assert frame["followers_snapshot"].tolist() == [40, 60]
    assert payload["metrics"]["current_period"]["metrics"]["followers_snapshot"] == 60
    assert [tiktok._fmt_duration(value) for value in (0, 61, 3661)] == ["0m 0s", "1m 1s", "1h 1m 1s"]


def test_youtube_negative_likes_and_duration_format():
    from streamlit_app.page import youtube

    payload = json.loads((FIXTURES / "social_contract_baseline.json").read_text(encoding="utf-8"))["youtube_current"]
    frame = youtube._daily_dataframe(payload["daily_rows"])
    assert frame["likes"].tolist() == [-2]
    assert [youtube._fmt_duration(value) for value in (0, 61, 3661)] == ["0m 0s", "1m 1s", "1h 1m 1s"]
