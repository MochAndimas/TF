"""Capture Overview rendering with synthetic API data and access settings."""

import json

import pytest
from streamlit.testing.v1 import AppTest

from scripts.verification.test_social_ui_baseline import FIXTURES, ui_snapshot


def render_overview(allow_install, fail, comparison=False):
    source = '''
import asyncio
import json
from datetime import date
from types import SimpleNamespace
from unittest.mock import patch
import streamlit as st
from streamlit_app.page import overview as page
from streamlit_app.functions import chart_comparison
from scripts.verification.test_overview_fetch_baseline import payload_for

st.session_state["access_token"] = "synthetic"
st.session_state["allowed_pages"] = ["install"] if ALLOW else []
async def fetch(**kwargs):
    ok = kwargs["uri"] != FAIL
    raw = json.loads(INSTALL) if kwargs["uri"] == "install/analytics" else payload_for(kwargs["uri"])
    return SimpleNamespace(ok=ok, raw=raw if ok else None,
                           message="synthetic error" if not ok else None)
async def compare_fetch(**kwargs):
    raw = json.loads(INSTALL) if kwargs["uri"] == "install/analytics" else payload_for(kwargs["uri"])
    return SimpleNamespace(ok=True, data=raw["data"], message=None)
with patch.object(page, "fetch_api_result", fetch), \
     patch.object(chart_comparison, "fetch_api_result", compare_fetch), \
     patch.object(page, "render_period_filter", return_value=(date(2026, 11, 2), date(2026, 11, 2))):
    asyncio.run(page.show_overview_page("synthetic"))
'''.replace("ALLOW", repr(allow_install)).replace("FAIL", repr(fail)).replace(
        "INSTALL", repr(json.dumps(json.loads((FIXTURES / "api_contract_baseline.json").read_text(encoding="utf-8"))["install"]["body"]))
    )
    app = AppTest.from_string(source, default_timeout=60).run()
    assert not app.exception
    if comparison:
        assert app.toggle
        app.toggle[0].set_value(True).run()
        assert not app.exception
    return app


@pytest.mark.parametrize("allow_install,fail", [
    (False, None), (True, None), (True, "overview/campaign-cost"),
])
def test_overview_matches_pre_refactor_baseline(allow_install, fail):
    key = "error" if fail else "install" if allow_install else "no_install"
    expected = json.loads((FIXTURES / f"overview_ui_{key}_baseline.json").read_text(encoding="utf-8"))
    assert ui_snapshot(render_overview(allow_install, fail)) == expected


def test_overview_comparison_matches_pre_refactor_baseline():
    expected = json.loads((FIXTURES / "overview_ui_comparison_baseline.json").read_text(encoding="utf-8"))
    app = render_overview(True, None, comparison=True)
    assert app.toggle[0].value is True
    assert ui_snapshot(app) == expected
