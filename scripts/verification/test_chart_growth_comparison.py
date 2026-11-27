"""Chart selection drives page metrics through a request-scoped baseline."""
import asyncio
from datetime import date

import httpx
from fastapi import FastAPI
from streamlit.testing.v1 import AppTest

from app.utils.period_comparison import AnalyticsComparisonMiddleware, previous_period_range


def test_chart_callbacks_update_growth_before_cards_and_restore_default():
    app = AppTest.from_string('''
from datetime import date
import streamlit as st
from streamlit_app.functions.comparison import active_chart_comparison
from streamlit_app.functions.chart_comparison import comparison_period
st.session_state["analytics_comparison"] = "month_to_date"
dates = (date(2026,11,1), date(2026,11,27))
selected = active_chart_comparison(dates)
st.write(str(selected["period"] if selected else "default"))
for key in ("first", "second"):
    comparison_period(dates, key)
''').run()
    app.toggle(key="first_compare").set_value(True).run()
    assert "2026, 10, 1" in app.markdown[0].value
    app.selectbox(key="first_compare_mode").set_value("Previous year").run()
    assert "2025, 11, 1" in app.markdown[0].value
    app.toggle(key="second_compare").set_value(True).run()
    assert "2026, 10, 1" in app.markdown[0].value
    app.toggle(key="second_compare").set_value(False).run()
    assert "2025, 11, 1" in app.markdown[0].value
    app.toggle(key="first_compare").set_value(False).run()
    assert "default" in app.markdown[0].value
    assert not app.exception


def test_request_baseline_validation_and_context_isolation():
    app = FastAPI()
    app.add_middleware(AnalyticsComparisonMiddleware)

    @app.get("/metrics")
    async def metrics(start_date: date, end_date: date):
        await asyncio.sleep(0)
        first, last = previous_period_range(start_date, end_date)
        return {"start": first.isoformat(), "end": last.isoformat()}

    async def run():
        async with httpx.AsyncClient(transport=httpx.ASGITransport(app=app), base_url="http://test") as client:
            base = {"start_date": "2026-11-01", "end_date": "2026-11-27", "comparison": "month_to_date"}
            yearly, default = await asyncio.gather(
                client.get("/metrics", params={**base, "comparison_start": "2025-11-01", "comparison_end": "2025-11-27"}),
                client.get("/metrics", params=base),
            )
            assert yearly.json() == {"start": "2025-11-01", "end": "2025-11-27"}
            assert default.json() == {"start": "2026-10-01", "end": "2026-10-27"}
            custom = await client.get("/metrics", params={**base, "comparison_start": "2027-01-01", "comparison_end": "2027-01-07"})
            assert custom.json() == {"start": "2027-01-01", "end": "2027-01-07"}
            for extra in ({"comparison_start": "bad"}, {"comparison_start": "2026-11-02", "comparison_end": "2026-11-01"}):
                assert (await client.get("/metrics", params={**base, **extra})).status_code == 422
    asyncio.run(run())


def test_selection_is_scoped_to_page_and_primary_dates():
    app = AppTest.from_string('''
from datetime import date
import streamlit as st
from streamlit_app.functions.comparison import active_chart_comparison, comparison_cache_key
from streamlit_app.functions.chart_comparison import comparison_period
st.session_state["analytics_comparison"] = "month_to_date"
page = st.selectbox("Page", ["management", "ois"])
st.query_params["page"] = page
dates = (date(2026,11,1), date(2026,11,27))
st.write(str(active_chart_comparison(dates)))
st.write(str(active_chart_comparison((date(2026,10,1), date(2026,10,27)))))
st.write(str(comparison_cache_key()))
comparison_period(dates, page)
''').run()
    initial = app.markdown[2].value
    app.toggle(key="management_compare").set_value(True).run()
    assert "2026, 10, 1" in app.markdown[0].value
    assert app.markdown[1].value == "None"
    assert app.markdown[2].value != initial
    app.selectbox[0].set_value("ois").run()
    assert app.markdown[0].value == "None"
    assert not app.exception


def test_api_and_cards_keep_two_sections_independent():
    app = AppTest.from_string('''
import asyncio
from datetime import date
from unittest.mock import patch
import httpx
import streamlit as st
from streamlit_app.functions.api import fetch_api_result
from streamlit_app.functions.chart_comparison import comparison_period
st.session_state["analytics_comparison"] = "month_to_date"
dates = (date(2026,11,1), date(2026,11,27))
class Client:
    async def __aenter__(self): return self
    async def __aexit__(self, *args): pass
    async def request(self, **kwargs):
        params = kwargs["params"]
        return httpx.Response(200, request=httpx.Request("GET", kwargs["url"]), json={
            "data": {"baseline": params.get("comparison_start", "default")}})
async def render():
    for section in ("register", "deposit"):
        with patch("streamlit_app.functions.api.get_access_token", return_value="test"), patch("httpx.AsyncClient", return_value=Client()):
            result = await fetch_api_result(st, "http://test", "same-endpoint", params={
                "start_date":"2026-11-01", "end_date":"2026-11-27"}, growth_scope=section)
        st.metric(section, result.data["baseline"])
        comparison_period(dates, section, growth_scope=section)
asyncio.run(render())
''').run()
    app.toggle(key="register_compare").set_value(True).run()
    app.selectbox(key="register_compare_mode").set_value("Previous year").run()
    assert [metric.value for metric in app.metric] == ["2025-11-01", "default"]
    app.toggle(key="deposit_compare").set_value(True).run()
    assert [metric.value for metric in app.metric] == ["2025-11-01", "2026-10-01"]
    app.toggle(key="register_compare").set_value(False).run()
    assert [metric.value for metric in app.metric] == ["default", "2026-10-01"]
    assert not app.exception
