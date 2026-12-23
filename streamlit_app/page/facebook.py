"""Streamlit page for Facebook Page analytics."""

from __future__ import annotations

from streamlit_app.functions.chart_comparison import ChartComparison

from streamlit_app.functions.comparison import select_comparison, comparison_cache_key

import datetime as dt

import pandas as pd
import plotly.graph_objects as go
import streamlit as st

from streamlit_app.functions.dates import campaign_preset_ranges
from streamlit_app.functions.metrics import _render_metric_with_growth, _campaign_format_growth
from streamlit_app.page.campaign_components.common import PAGE_STYLE
from streamlit_app.page.socmed_components.api import fetch_legacy_socmed_payload
from streamlit_app.page.socmed_components.facebook_frames import (
    _daily_dataframe,
    _media_daily_dataframe,
    _media_dataframe,
)
from streamlit_app.page.socmed_components.facebook_figures import (
    _date_labels,
    _fmt_post_type,
    _build_followers_figure,
    _build_daily_performance_figure,
    _build_reaction_figure,
    _build_media_activity_figure,
    _build_media_type_figure,
    _build_top_posts_figure,
)
from streamlit_app.page.socmed_components.facebook_sections import (
    _fmt_int,
    _fmt_float,
    _fmt_pct,
    _fmt_ms_hours,
    _fmt_ms_duration,
    _render_metrics,
    _render_daily_table,
    _render_media_metrics,
    _render_media_table,
)
from streamlit_app.page.socmed_components.revenue import render_revenue_with_comparison, revenue_comparison_for_period


def _render_filters() -> tuple[dt.date | None, dt.date | None]:
    st.markdown(PAGE_STYLE, unsafe_allow_html=True)
    st.markdown('<div class="campaign-title">Facebook</div>', unsafe_allow_html=True)
    presets = campaign_preset_ranges(dt.date.today())
    date_range_key = "facebook_analytics_date_range"
    period_key = "facebook_analytics_period"
    if date_range_key not in st.session_state:
        st.session_state[date_range_key] = presets["This Month"]
    if period_key not in st.session_state:
        st.session_state[period_key] = "This Month"

    with st.container(border=True):
        selected_period = st.selectbox(
            "Periods",
            options=list(presets.keys()),
            key=period_key,
        )
        select_comparison(selected_period)
        if selected_period == "Custom Range":
            selected = st.date_input("Select Date Range", key=date_range_key)
            if not isinstance(selected, tuple) or len(selected) != 2:
                st.warning("Please select a valid date range.")
                return None, None
            return selected
        start_date, end_date = presets[selected_period]
        if st.session_state.get(date_range_key) != (start_date, end_date):
            st.session_state[date_range_key] = (start_date, end_date)
        return start_date, end_date


async def show_facebook_page(host: str) -> None:
    start_date, end_date = _render_filters()
    if not start_date:
        return
    if start_date > end_date:
        st.warning("Start date cannot be after end date.")
        return

    revenue_comparison = revenue_comparison_for_period(st.session_state.get("facebook_analytics_period"))
    selected_range = (start_date, end_date, revenue_comparison) + comparison_cache_key()
    should_fetch = (
        "facebook_analytics_payload" not in st.session_state
        or "growth_percentage" not in st.session_state.get("facebook_analytics_payload", {}).get("data", {}).get("media_summary", {})
        or "revenue" not in st.session_state.get("facebook_analytics_payload", {}).get("data", {})
        or "daily_rows" not in st.session_state.get("facebook_analytics_payload", {}).get("data", {}).get("revenue", {})
        or st.session_state.get("facebook_analytics_range") != selected_range
    )
    if should_fetch:
        if not st.session_state.get("access_token"):
            st.error("Session invalid. Please log in again.")
            return
        with st.spinner("Fetching Facebook analytics..."):
            response = await fetch_legacy_socmed_payload(
                host=host,
                uri="facebook/analytics",
                revenue_comparison=revenue_comparison,
                start_date=start_date,
                end_date=end_date,
                fallback_message="Failed to fetch Facebook analytics.",
            )
        if response is None:
            return
        st.session_state["facebook_analytics_payload"] = response
        st.session_state["facebook_analytics_range"] = selected_range

    payload = st.session_state.get("facebook_analytics_payload", {}).get("data", {})
    compare = ChartComparison(host, (start_date, end_date), "facebook", "facebook/analytics", payload, params={"revenue_comparison": revenue_comparison})
    daily_df = _daily_dataframe(payload.get("daily_rows", []))
    media_daily_df = _media_daily_dataframe(payload.get("media_daily_rows", []))
    media_df = _media_dataframe(payload.get("media_rows", []))

    base_compare = compare
    revenue_compare = base_compare.for_section("revenue")
    revenue_payload = await revenue_compare.metrics_payload()
    await render_revenue_with_comparison(revenue_payload.get("revenue"), revenue_compare)
    compare = base_compare.for_section("account")
    payload = await compare.metrics_payload()
    st.markdown("## Account insights")
    _render_metrics(payload.get("metrics", {}))
    followers_figure = compare.figure(lambda data, dates: _build_followers_figure(_daily_dataframe(data.get("daily_rows", []))))
    performance_figure = compare.figure(lambda data, dates: _build_daily_performance_figure(_daily_dataframe(data.get("daily_rows", []))))
    for column, figure in zip(st.columns(2, gap="small"), [followers_figure, performance_figure]):
        figure.update_layout(height=440)
        with column:
            with st.container(border=True):
                await compare.render(figure, width="stretch")

    reaction_figure = _build_reaction_figure(daily_df)
    reaction_figure.update_layout(height=380)
    with st.container(border=True):
        await compare.render(reaction_figure, width="stretch")
    with st.container(border=True):
        _render_daily_table(daily_df)

    compare = base_compare.for_section("media")
    payload = await compare.metrics_payload()
    st.markdown("## Media Insights")
    media_summary = payload.get("media_summary", {})
    _render_media_metrics(media_summary)
    media_activity_figure = compare.figure(lambda data, dates: _build_media_activity_figure(_media_daily_dataframe(data.get("media_daily_rows", []))))
    media_type_figure = compare.figure(lambda data, dates: _build_media_type_figure(data.get("media_summary", {})))
    for column, figure in zip(st.columns(2, gap="small"), [media_activity_figure, media_type_figure]):
        figure.update_layout(height=440)
        with column:
            with st.container(border=True):
                await compare.render(figure, width="stretch")
    top_posts_figure = compare.figure(lambda data, dates: _build_top_posts_figure(_media_dataframe(data.get("media_rows", []))))
    top_posts_figure.update_layout(height=430)
    with st.container(border=True):
        await compare.render(top_posts_figure, width="stretch")
    with st.container(border=True):
        _render_media_table(media_df)
