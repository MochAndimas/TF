"""Exercise the management page using its synthetic API response."""

import json
from pathlib import Path

import pytest
from streamlit.testing.v1 import AppTest


@pytest.mark.parametrize("success", [True, False])
def test_management_page_uses_existing_endpoint_and_handles_response(success):
    fixture = Path(__file__).parent / "fixtures" / "api_contract_baseline.json"
    data = json.loads(fixture.read_text(encoding="utf-8"))["management"]["body"]["data"]
    source = '''
import asyncio
import json
from datetime import date
from types import SimpleNamespace
from unittest.mock import patch
import streamlit as st
from streamlit_app.page import overview_management as page

async def fetch(**kwargs):
    st.session_state["requested_uri"] = kwargs["uri"]
    return SimpleNamespace(ok=SUCCESS, data=json.loads(PAYLOAD), message="Synthetic error")
with patch.object(page, "fetch_api_result", fetch), \\
     patch.object(page, "render_period_filter", return_value=(date(2026, 11, 1), date(2026, 11, 1))):
    asyncio.run(page.show_overview_management_page("synthetic"))
'''.replace("SUCCESS", repr(success)).replace("PAYLOAD", repr(json.dumps(data)))
    app = AppTest.from_string(source, default_timeout=60).run()
    assert not app.exception
    assert app.session_state["requested_uri"] == "deposit-revenue/register-total"
    if success:
        assert any(item.label == "Total Register" for item in app.metric)
        assert len(app.get("plotly_chart")) > 0
    else:
        assert any("Synthetic error" in item.value for item in app.error)
