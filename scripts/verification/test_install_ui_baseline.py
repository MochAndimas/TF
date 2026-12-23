"""Compare the three Install views with synthetic pre-refactor snapshots."""

import json
import math
from datetime import date

import pytest
from streamlit.testing.v1 import AppTest

from scripts.verification.test_social_ui_baseline import FIXTURES, ui_snapshot


VIEWS = ("Overview", "Google Play", "Apple App Store")


def render_install(view, mode, comparison=False):
    contracts = json.loads((FIXTURES / "api_contract_baseline.json").read_text(encoding="utf-8"))
    payload = contracts["install_empty" if mode == "empty" else "install"]["body"]
    source = '''
import asyncio
import json
from contextlib import nullcontext
from datetime import date
from types import SimpleNamespace
from unittest.mock import patch
import streamlit as st
from streamlit_app.page import install as page
from streamlit_app.functions import chart_comparison

st.session_state["access_token"] = "synthetic"
st.session_state["install_platform_view"] = VIEW
async def fetch(*args):
    if MODE == "error":
        st.error("Synthetic install error")
        return None
    return json.loads(PAYLOAD)
async def compare_fetch(**kwargs):
    return SimpleNamespace(ok=True, data=json.loads(PAYLOAD)["data"], message=None)
filter_override = patch.object(page, "_render_period_filter", return_value=(date(2026, 11, 2), date(2026, 11, 2))) if COMPARISON else nullcontext()
view_override = patch.object(st, "segmented_control", return_value=VIEW) if COMPARISON else nullcontext()
with patch.object(page, "_fetch_install_payload", fetch), \
     patch.object(chart_comparison, "fetch_api_result", compare_fetch), filter_override, view_override:
    asyncio.run(page.show_install_page("synthetic"))
'''.replace("VIEW", repr(view)).replace("MODE", repr(mode)).replace("PAYLOAD", repr(json.dumps(payload))).replace("COMPARISON", repr(comparison))
    app = AppTest.from_string(source, default_timeout=60).run()
    assert not app.exception
    if comparison:
        assert app.toggle
        app.toggle[0].set_value(True).run()
        assert not app.exception
    return app


@pytest.mark.parametrize("view", VIEWS)
@pytest.mark.parametrize("mode", ("data", "empty", "error"))
def test_install_view_matches_pre_refactor_baseline(view, mode):
    key = {"Overview": "overview", "Google Play": "google", "Apple App Store": "apple"}[view]
    expected = json.loads((FIXTURES / f"install_{key}_{mode}_baseline.json").read_text(encoding="utf-8"))
    assert ui_snapshot(render_install(view, mode)) == expected


@pytest.mark.parametrize("view", VIEWS)
def test_install_comparison_matches_pre_refactor_baseline(view):
    key = {"Overview": "overview", "Google Play": "google", "Apple App Store": "apple"}[view]
    expected = json.loads((FIXTURES / f"install_{key}_comparison_baseline.json").read_text(encoding="utf-8"))
    app = render_install(view, "data", comparison=True)
    assert app.toggle[0].value is True
    assert ui_snapshot(app) == expected


def test_install_combination_preserves_missing_platform_dates_and_growth():
    from streamlit_app.page import install

    play = {
        "metrics": {
            "current_period": {"metrics": {"installers": 10, "uninstallers": 2, "active_devices": 50}},
            "previous_period": {"metrics": {"installers": 5, "uninstallers": 1, "active_devices": 40}},
        },
        "daily_rows": [
            {"date": "2026-11-01", "installers": 3, "uninstallers": 1, "active_devices": 10},
            {"date": "2026-11-03", "installers": 7, "uninstallers": 1, "active_devices": 50},
        ],
    }
    apple = {
        "metrics": {
            "current_period": {"metrics": {"total_downloads": 4, "deletions": 1, "active_devices": 20}},
            "previous_period": {"metrics": {"total_downloads": 2, "deletions": 0, "active_devices": 10}},
        },
        "daily_rows": [
            {"date": "2026-11-02", "total_downloads": 1, "deletions": 0, "active_devices": 10},
            {"date": "2026-11-03", "total_downloads": 3, "deletions": 1, "active_devices": 20},
        ],
    }
    combined = install._combine_install_data(play, apple)
    rows = combined["daily_rows"]
    assert [row["date"] for row in rows] == ["2026-11-01", "2026-11-02", "2026-11-03"]
    assert math.isnan(rows[0]["active_devices"]) and math.isnan(rows[1]["active_devices"])
    assert rows[2]["active_devices"] == 70 and rows[2]["churn_rate"] == 20.0
    assert combined["metrics"]["current_period"]["metrics"]["churn_rate"] == 21.43
    assert combined["metrics"]["growth_percentage"]["installers"] == 100.0


def test_install_custom_date_filter():
    app = AppTest.from_string('''
import streamlit as st
from streamlit_app.page import install
st.session_state["filter_result"] = install._render_period_filter()
''', default_timeout=30).run()
    app.selectbox(key="install_period").set_value("Custom Range").run()
    selected = (date(2026, 11, 1), date(2026, 11, 3))
    app.date_input(key="install_date_range").set_value(selected).run()
    assert not app.exception
    assert app.session_state["filter_result"] == selected
