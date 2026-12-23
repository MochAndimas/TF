"""Preserve UI behavior while clarifying existing function names."""

import asyncio
import inspect
import json
from datetime import date, timedelta
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import Mock

import pytest
from streamlit.testing.v1 import AppTest

from streamlit_app.app_shell import navigation
from streamlit_app.app_shell.config import PAGE_HANDLERS
from streamlit_app.page import register
from streamlit_app.page.campaign_components import brand_awareness, remarketing, user_acquisition
from streamlit_app.page.update_data_components import form


ROW = {"campaign_source": "google", "campaign_id": "C1", "campaign_name": "Campaign",
       "ad_group": "Group", "ad_name": "Ad", "spend": 100, "impressions": 1000,
       "clicks": 20, "leads": 4}


def test_navigation_updates_query_parameter_only(monkeypatch):
    query = {"other": "value"}
    monkeypatch.setattr(navigation, "st", SimpleNamespace(query_params=query))
    navigation.sync_page_url_hash("overview")
    assert query == {"other": "value", "page": navigation.PAGE_SLUGS["overview"]}
    navigation.sync_page_url_hash("unknown")
    navigation.sync_page_url_hash(None)
    assert query == {"other": "value", "page": navigation.PAGE_SLUGS["overview"]}
    navigation.sync_page_query_param(page_key="home")
    assert query["page"] == navigation.PAGE_SLUGS["home"]


def test_new_and_legacy_names_keep_identity_and_signatures():
    pairs = [
        (navigation.sync_page_url_hash, navigation.sync_page_query_param),
        (register.create_account, register.show_account_management_page),
        (form.resolve_date_input, form.resolve_or_render_update_date_range),
        *((module.build_performance_table, module.select_and_build_performance_table)
          for module in (user_acquisition, brand_awareness, remarketing)),
    ]
    for legacy, descriptive in pairs:
        assert legacy is descriptive
        assert inspect.signature(legacy) == inspect.signature(descriptive)
    assert PAGE_HANDLERS["register"] is register.create_account


@pytest.mark.parametrize("component,widget_key", [
    ("ua", "campaign_performance_level"),
    ("brand", "brand_awareness_performance_level"),
    ("remarketing", "remarketing_performance_level"),
])
@pytest.mark.parametrize("option_index,expected_column", [(0, "campaign_id"), (1, "ad_group"), (2, "ad_name")])
def test_performance_level_and_widget_key(monkeypatch, component, widget_key, option_index, expected_column):
    select = Mock(side_effect=lambda label, options, key: options[option_index])
    if component == "ua":
        target = user_acquisition
        monkeypatch.setattr(user_acquisition, "st", SimpleNamespace(selectbox=select))
    else:
        target = brand_awareness if component == "brand" else remarketing
        monkeypatch.setattr(brand_awareness, "st", SimpleNamespace(selectbox=select))
    selected, column, label, frame = target.build_performance_table(detail_rows=[ROW])
    assert selected == select.call_args.kwargs["options"][option_index]
    assert select.call_args.kwargs["key"] == widget_key
    assert column == expected_column and label in frame.columns and len(frame) == 1
    new_selected, new_column, new_label, new_frame = target.select_and_build_performance_table(detail_rows=[ROW])
    assert (new_selected, new_column, new_label) == (selected, column, label)
    assert new_frame.equals(frame)


def test_update_date_modes_and_invalid_custom_range(monkeypatch):
    today = date.today()
    presets = form.date_presets(today)
    assert form.resolve_date_input("auto", "Yesterday", presets) == (today - timedelta(days=1),) * 2
    assert form.resolve_date_input("manual", "Last 7 Days", presets) == presets["Last 7 Days"]
    widget = Mock(return_value=(date(2026, 1, 2), date(2026, 1, 3)))
    monkeypatch.setattr(form, "st", SimpleNamespace(date_input=widget))
    assert form.resolve_date_input("manual", "Custom Range", presets) == (date(2026, 1, 2), date(2026, 1, 3))
    assert form.resolve_or_render_update_date_range(mode="manual", preset_key="Custom Range", presets=presets) == (date(2026, 1, 2), date(2026, 1, 3))
    assert widget.call_args.kwargs["key"] == "update_date_range"
    widget.return_value = (date(2026, 1, 3), date(2026, 1, 2))
    with pytest.raises(ValueError, match="Start date cannot be after end date"):
        form.resolve_date_input("manual", "Custom Range", presets)
    widget.return_value = (date(2026, 1, 2),)
    with pytest.raises(ValueError, match="Please select a start and end date"):
        form.resolve_date_input("manual", "Custom Range", presets)


def test_account_management_page_with_synthetic_users():
    app = AppTest.from_string('''
import asyncio
from unittest.mock import patch
import pandas as pd
import streamlit as st
from streamlit_app.page import register

st.session_state["access_token"] = "synthetic"
async def accounts(host, deleted=False):
    rows = [] if deleted else [{"user_id": "u1", "email": "test@example.invalid", "fullname": "Synthetic", "role": "analyst"}]
    return pd.DataFrame(rows, columns=["user_id", "email", "fullname", "role"])
with patch.object(register, "get_accounts", accounts):
    asyncio.run(register.create_account("synthetic"))
''', default_timeout=30).run()
    assert not app.exception
    assert any(item.label == "Total Accounts" and item.value == "1" for item in app.metric)
    assert any("Account Management" in item.value for item in app.markdown)
    app.selectbox[0].set_value("Finance").run()
    assert not app.exception
    assert any("No account records found" in item.value for item in app.info)


def test_legacy_campaign_page_patch_still_controls_table():
    fixture = Path(__file__).parent / "fixtures" / "api_contract_baseline.json"
    baseline = json.loads(fixture.read_text(encoding="utf-8"))["campaign"]["body"]
    source = '''
import asyncio
import json
from unittest.mock import patch
import streamlit as st
from streamlit_app.page import user_acquisition as page

st.session_state["access_token"] = "synthetic"
async def fetch(**kwargs):
    return json.loads(PAYLOAD)
def legacy_table(detail_rows):
    st.session_state["legacy_table_called"] = True
    return "Synthetic Table", None, None, None
with patch.object(page, "fetch_legacy_campaign_payload", fetch), \\
     patch.object(page, "build_performance_table", legacy_table):
    asyncio.run(page.show_user_acquisition_page("synthetic"))
'''.replace("PAYLOAD", repr(json.dumps(baseline)))
    app = AppTest.from_string(source, default_timeout=60).run()
    assert not app.exception
    assert app.session_state["legacy_table_called"]
    assert any("Synthetic Table" in item.value for item in app.markdown)


def test_legacy_update_form_patch_still_resolves_dates():
    source = '''
from datetime import date
from unittest.mock import patch
import streamlit as st
from streamlit_app.page.update_data_components import form

def legacy_resolver(mode, preset_key, presets):
    return date(2026, 1, 1), date(2026, 1, 2)
with patch.object(form, "resolve_date_input", legacy_resolver):
    result = form.render_update_form()
st.session_state["resolved_dates"] = (result["from_date"], result["to_date"])
'''
    app = AppTest.from_string(source, default_timeout=30).run()
    app.selectbox(key="update_data_source").set_value("Google Ads (API)").run()
    app.selectbox(key="update_period").set_value("Yesterday").run()
    assert not app.exception
    assert app.session_state["resolved_dates"] == (date(2026, 1, 1), date(2026, 1, 2))
