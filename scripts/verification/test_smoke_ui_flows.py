"""Exercise dashboard UI flows with synthetic auth and API responses only."""

import json
from pathlib import Path

import pytest
from streamlit.testing.v1 import AppTest


def test_login_validation_failure_and_success():
    app = AppTest.from_string('''
import asyncio
from unittest.mock import patch
import streamlit as st
from streamlit_app.page import login

st.session_state.setdefault("logged_in", False)
st.session_state.setdefault("bridge_mode", "fail")

def response(host, component_key):
    st.session_state.auth_bridge_request = None
    if st.session_state.bridge_mode == "fail":
        return {"ok": False, "payload": {"detail": "Synthetic invalid credentials"}}
    return {"ok": True, "payload": {"success": True, "user_id": "test-user",
                                      "access_token": "test-token", "role": "analyst"}}

if not st.session_state.logged_in:
    with patch.object(login, "consume_auth_bridge_response", response):
        asyncio.run(login.show_login_page("synthetic"))
else:
    st.write("Signed in")
''', default_timeout=30).run()
    app.button[0].click().run()
    assert any("Email and password are required" in item.value for item in app.warning)
    app.text_input[0].set_value("synthetic@example.invalid")
    app.text_input[1].set_value("synthetic-password")
    app.button[0].click().run()
    assert any("Synthetic invalid credentials" in item.value for item in app.error)
    assert not app.session_state["logged_in"]
    app.session_state["bridge_mode"] = "success"
    app.button[0].click().run()
    assert not app.exception
    assert app.session_state["logged_in"]
    assert app.session_state["role"] == "analyst"
    assert app.session_state["_user_id"] == "test-user"


@pytest.mark.parametrize("successful", [True, False])
def test_session_restore_with_synthetic_bridge(successful):
    source = '''
from unittest.mock import patch
import streamlit as st
from streamlit_app.app_shell import session

session.initialize_session_state()
def response(host, component_key):
    st.session_state.auth_bridge_request = None
    return {"ok": SUCCESS, "payload": {"success": SUCCESS, "user_id": "test-user",
                                        "access_token": "test-token", "role": "analyst"}}
with patch.object(session, "consume_auth_bridge_response", response):
    session.restore_login_state_from_cookie("synthetic")
st.write("restore finished")
'''.replace("SUCCESS", str(successful))
    app = AppTest.from_string(source, default_timeout=30).run()
    assert not app.exception
    assert app.session_state["auth_restore_completed"]
    assert app.session_state["logged_in"] is successful
    assert app.session_state["role"] == ("analyst" if successful else None)


def test_role_navigation_and_page_selection():
    app = AppTest.from_string('''
from unittest.mock import patch
import streamlit as st
from streamlit_app.app_shell import navigation

st.session_state.setdefault("role", "analyst")
st.session_state.setdefault("page", "update_data")
async def logout(*args):
    pass
with patch.object(navigation, "logout", logout), \\
     patch.object(navigation, "resolve_public_page_from_query_params", return_value=None):
    selected = navigation.render_sidebar_navigation("synthetic")
st.session_state["selected_result"] = selected
''', default_timeout=30).run()
    assert not app.exception
    assert app.session_state["selected_result"] == "home"
    assert "update_data" not in app.session_state["allowed_pages"]
    app.button(key="nav_install").click().run()
    assert app.session_state["selected_result"] == "install"
    app.session_state["role"] = "superadmin"
    app.run()
    assert "update_data" in app.session_state["allowed_pages"]
    app.button(key="nav_update_data").click().run()
    assert app.session_state["selected_result"] == "update_data"


def test_update_form_success_and_error_without_real_etl():
    app = AppTest.from_string('''
import asyncio
from types import SimpleNamespace
from unittest.mock import patch
import streamlit as st
from streamlit_app.page import update_data

st.session_state.setdefault("access_token", "synthetic")
st.session_state.setdefault("result_mode", "success")
async def snapshot(*args):
    return False
async def history(*args, **kwargs):
    return SimpleNamespace(is_success=True, json=lambda: {"available": False})
async def trigger(host, token, payload):
    st.session_state.last_update = payload
    if st.session_state.result_mode == "error":
        return {"response": SimpleNamespace(status_code=503), "data": {"detail": "Synthetic update error"}}
    return {"response": SimpleNamespace(status_code=200), "data": {"run_id": "synthetic-run"}}
async def poll(*args):
    return {"status_placeholder": st.empty(), "progress_placeholder": st.empty(),
            "final_status": "success", "final_message": "Synthetic update complete",
            "final_error": None, "final_rows_loaded": 1, "final_duration_ms": 15}
with patch.object(update_data, "has_successful_snapshot", snapshot), \\
     patch.object(update_data, "historical_csv_request", history), \\
     patch.object(update_data, "trigger_update_job", trigger), \\
     patch.object(update_data, "poll_update_job", poll):
    asyncio.run(update_data.show_update_page("synthetic"))
''', default_timeout=30).run()
    app.button(key="update_submit").click().run()
    assert any("select a data source" in item.value for item in app.warning)
    app.selectbox(key="update_data_source").set_value("Google Ads (API)").run()
    app.selectbox(key="update_period").set_value("Yesterday").run()
    app.button(key="update_submit").click().run()
    assert not app.exception
    assert app.session_state["last_update"]["data"] == "google_ads"
    assert app.session_state["last_update"]["types"] == "manual"
    assert any("Synthetic update complete" in item.value for item in app.success)
    app.session_state["result_mode"] = "error"
    app.button(key="update_submit").click().run()
    assert any("Synthetic update error" in item.value for item in app.error)


@pytest.mark.parametrize("mode", ["data", "empty", "error"])
def test_user_acquisition_renders_baseline_and_states(mode):
    fixture_path = Path(__file__).parent / "fixtures" / "api_contract_baseline.json"
    baseline = json.loads(fixture_path.read_text(encoding="utf-8"))["campaign"]["body"]
    source = '''
import asyncio
import json
from unittest.mock import patch
import streamlit as st
from streamlit_app.page import user_acquisition as page

st.session_state.setdefault("access_token", "synthetic")
payload = json.loads(BASELINE)
async def fetch(**kwargs):
    if MODE == "error":
        st.error("Synthetic analytics error")
        return None
    if MODE == "empty":
        payload["data"]["ads_campaign_details"]["google"]["rows"] = []
    return payload
with patch.object(page, "fetch_legacy_campaign_payload", fetch):
    asyncio.run(page.show_user_acquisition_page("synthetic"))
'''.replace("BASELINE", repr(json.dumps(baseline))).replace("MODE", repr(mode))
    app = AppTest.from_string(source, default_timeout=60).run()
    assert not app.exception
    if mode == "error":
        assert any("Synthetic analytics error" in item.value for item in app.error)
        return
    assert len(app.metric) >= 5
    assert len(app.get("plotly_chart")) >= 3
    if mode == "empty":
        assert any("No campaign data" in item.value for item in app.info)
    else:
        assert len(app.dataframe) >= 1
        app.selectbox(key="campaign_ads_source").set_value("Facebook Ads").run()
        assert not app.exception


def test_user_acquisition_git_baseline_component_output_matches_current():
    path = Path(__file__).parent / "ui_visual_baseline.py"
    apps = []
    for variant in ("baseline", "current"):
        app = AppTest.from_file(str(path), default_timeout=60)
        app.query_params["variant"] = variant
        app.run()
        assert not app.exception
        apps.append(app)
    baseline, current = apps
    assert [(x.label, x.value, x.delta) for x in baseline.metric] == [
        (x.label, x.value, x.delta) for x in current.metric
    ]
    assert [(x.label, x.value) for x in baseline.selectbox] == [
        (x.label, x.value) for x in current.selectbox
    ]
    assert [x.value for x in baseline.markdown] == [x.value for x in current.markdown]
    baseline_figures = [json.loads(x.proto.spec) for x in baseline.get("plotly_chart")]
    current_figures = [json.loads(x.proto.spec) for x in current.get("plotly_chart")]
    assert baseline_figures and baseline_figures == current_figures
    assert len(baseline.dataframe) == len(current.dataframe) > 0
    for expected, actual in zip(baseline.dataframe, current.dataframe):
        assert expected.value.equals(actual.value)
