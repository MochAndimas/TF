"""Exercise the User Acquisition session payload when backend data changes."""

from datetime import date

from streamlit.testing.v1 import AppTest


def test_user_acquisition_session_reuses_payload_until_range_changes():
    app = AppTest.from_string('''
import asyncio
from datetime import date
from unittest.mock import patch
import streamlit as st
from streamlit_app.page import user_acquisition as page

st.session_state.setdefault("server_version", 1)
st.session_state.setdefault("fetch_count", 0)
st.session_state.setdefault("test_start", date(2026, 11, 1))
st.session_state.setdefault("access_token", "synthetic")

async def fetch(**kwargs):
    st.session_state.fetch_count += 1
    version = st.session_state.server_version
    return {"data": {"ads_campaign_details": {"google": {"rows": []}},
                     "ads_metrics_with_growth": {"google": {"version": version}}}}

async def render_chart(*args, **kwargs):
    return None

def filters(**kwargs):
    return st.session_state.test_start, date(2026, 11, 30), "Google Ads"

with patch.object(page, "render_campaign_page_filters", filters), \\
     patch.object(page, "fetch_legacy_campaign_payload", fetch), \\
     patch.object(page, "render_campaign_metric_cards"), \\
     patch.object(page.ChartComparison, "render", render_chart):
    asyncio.run(page.show_user_acquisition_page("synthetic"))
''', default_timeout=30).run()
    assert not app.exception
    assert app.session_state["fetch_count"] == 1
    assert app.session_state["campaign_ads_payload"]["data"]["ads_metrics_with_growth"]["google"]["version"] == 1

    app.session_state["server_version"] = 2
    app.run()
    assert not app.exception
    assert app.session_state["fetch_count"] == 1
    assert app.session_state["campaign_ads_payload"]["data"]["ads_metrics_with_growth"]["google"]["version"] == 1

    app.session_state["test_start"] = date(2026, 11, 2)
    app.run()
    assert not app.exception
    assert app.session_state["fetch_count"] == 2
    assert app.session_state["campaign_ads_payload"]["data"]["ads_metrics_with_growth"]["google"]["version"] == 2
