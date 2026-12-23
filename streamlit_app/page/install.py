"""Streamlit page for Google Play Console and Apple App Store analytics."""

from __future__ import annotations

from streamlit_app.functions.chart_comparison import ChartComparison

from streamlit_app.functions.comparison import select_comparison, comparison_cache_key

import datetime as dt

from app.utils.period_comparison import growth_percentage as calculate_growth

import pandas as pd
import plotly.graph_objects as go
import streamlit as st

from streamlit_app.functions.api import fetch_api_result
from streamlit_app.functions.dates import campaign_preset_ranges
from streamlit_app.functions.metrics import _render_metric_with_growth, _campaign_format_growth
from streamlit_app.page.campaign_components.common import PAGE_STYLE, set_transparent_chart_background
from streamlit_app.page.install_components.data import (
    _daily_dataframe,
    _details_dataframe,
    _growth_percentage,
    _install_values,
    _normalize_apple_data,
    _combine_install_data,
    _overview_platform_frame,
)
from streamlit_app.page.install_components.figures import (
    _date_labels,
    _build_overview_figure,
    _build_active_device_trend_figure,
    _build_daily_figure,
)
from streamlit_app.page.install_components.sections import (
    _fmt_int,
    _fmt_float,
    _render_metric_card,
    _render_metrics,
    _render_overview,
    _render_install_analytics,
)


def _render_period_filter() -> tuple[dt.date | None, dt.date | None]:
    st.markdown(PAGE_STYLE, unsafe_allow_html=True)
    st.markdown('<div class="campaign-title">Install</div>', unsafe_allow_html=True)

    presets = campaign_preset_ranges(dt.date.today())
    if "install_date_range" not in st.session_state:
        st.session_state["install_date_range"] = presets["This Month"]
    if "install_period" not in st.session_state:
        st.session_state["install_period"] = "This Month"

    with st.container(border=True):
        selected_period = st.selectbox("Periods", options=list(presets.keys()), key="install_period")
        select_comparison(selected_period)
        if selected_period == "Custom Range":
            selected = st.date_input("Select Date Range", key="install_date_range")
            if not isinstance(selected, tuple) or len(selected) != 2:
                st.warning("Please select a valid date range.")
                return None, None
            return selected

        start_date, end_date = presets[selected_period]
        if st.session_state.get("install_date_range") != (start_date, end_date):
            st.session_state["install_date_range"] = (start_date, end_date)
        return start_date, end_date


async def _fetch_install_payload(host: str, start_date: dt.date, end_date: dt.date, package_name: str, country: str) -> dict[str, object] | None:
    result = await fetch_api_result(
        st=st,
        host=host,
        uri="install/analytics",
        method="GET",
        params={
            "start_date": start_date.isoformat(),
            "end_date": end_date.isoformat(),
            "package_name": package_name,
            "country": country,
        },
    )
    if result.ok and isinstance(result.raw, dict):
        return result.raw
    st.error(result.message or "Failed to fetch install analytics.")
    return None


async def show_install_page(host: str) -> None:
    start_date, end_date = _render_period_filter()
    if not start_date:
        return
    if start_date > end_date:
        st.warning("Start date cannot be after end date.")
        return

    platform = st.segmented_control(
        "Platform view",
        options=["Overview", "Google Play", "Apple App Store"],
        default="Overview",
        key="install_platform_view",
    ) or "Overview"

    package_name, country = "all", "all"

    selected_range = (start_date, end_date, package_name, country) + comparison_cache_key()
    should_fetch = "install_payload" not in st.session_state or st.session_state.get("install_range") != selected_range
    if should_fetch:
        if not st.session_state.get("access_token"):
            st.error("Session invalid. Please log in again.")
            return
        with st.spinner("Fetching install analytics..."):
            response = await _fetch_install_payload(host, start_date, end_date, package_name, country)
        if response is None:
            return
        st.session_state["install_payload"] = response
        st.session_state["install_range"] = selected_range

    data = st.session_state.get("install_payload", {}).get("data", {})
    compare = ChartComparison(host, (start_date, end_date), "install", "install/analytics", data, params={"package_name": package_name, "country": country})
    if platform == "Apple App Store":
        await _render_install_analytics(_normalize_apple_data(data.get("apple", {})), compare, title="Apple App Store")
    elif platform == "Overview":
        await _render_overview(data, data.get("apple", {}), compare)
    else:
        await _render_install_analytics(data, compare, title="Google Play")
