"""Streamlit page for Instagram social media analytics."""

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
from streamlit_app.page.socmed_components.instagram_frames import (
    _daily_dataframe,
    _media_daily_dataframe,
    _media_dataframe,
    _hashtag_dataframe,
    _best_time_dataframe,
)
from streamlit_app.page.socmed_components.instagram_figures import (
    _fmt_media_bucket,
    _date_labels,
    _build_growth_figure,
    _build_engagement_figure,
    _build_composition_figure,
    _build_media_engagement_figure,
    _build_media_type_figure,
    _build_top_media_figure,
    _build_hashtag_figure,
    _build_best_time_figure,
)
from streamlit_app.page.socmed_components.instagram_sections import (
    _fmt_int,
    _fmt_float,
    _fmt_pct,
    _fmt_ms_hours,
    _fmt_ms_duration,
    _render_metrics,
    _render_media_metrics,
    _render_best_time_metrics,
    _render_daily_table,
    _render_best_time_table,
    _render_hashtag_table,
    _render_media_table,
)
from streamlit_app.page.socmed_components.revenue import render_revenue_with_comparison, revenue_comparison_for_period


def _render_filters() -> tuple[dt.date | None, dt.date | None]:
    st.markdown(PAGE_STYLE, unsafe_allow_html=True)
    st.markdown('<div class="campaign-title">Instagram</div>', unsafe_allow_html=True)

    presets = campaign_preset_ranges(dt.date.today())
    date_range_key = "instagram_analytics_date_range"
    period_key = "instagram_analytics_period"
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
            start_date, end_date = selected
        else:
            start_date, end_date = presets[selected_period]
            if st.session_state.get(date_range_key) != (start_date, end_date):
                st.session_state[date_range_key] = (start_date, end_date)
    return start_date, end_date


async def show_instagram_page(host: str) -> None:
    start_date, end_date = _render_filters()
    if not start_date:
        return
    if start_date > end_date:
        st.warning("Start date cannot be after end date.")
        return

    revenue_comparison = revenue_comparison_for_period(st.session_state.get("instagram_analytics_period"))
    selected_range = (start_date, end_date, revenue_comparison) + comparison_cache_key()
    should_fetch = (
        "instagram_analytics_payload" not in st.session_state
        or "growth_percentage" not in st.session_state.get("instagram_analytics_payload", {}).get("data", {}).get("media_summary", {})
        or "revenue" not in st.session_state.get("instagram_analytics_payload", {}).get("data", {})
        or "daily_rows" not in st.session_state.get("instagram_analytics_payload", {}).get("data", {}).get("revenue", {})
        or st.session_state.get("instagram_analytics_range") != selected_range
    )
    if should_fetch:
        if not st.session_state.get("access_token"):
            st.error("Session invalid. Please log in again.")
            return
        with st.spinner("Fetching Instagram analytics..."):
            response = await fetch_legacy_socmed_payload(
                host=host,
                uri="instagram/analytics",
                revenue_comparison=revenue_comparison,
                start_date=start_date,
                end_date=end_date,
                fallback_message="Failed to fetch Instagram analytics.",
            )
        if response is None:
            return
        st.session_state["instagram_analytics_payload"] = response
        st.session_state["instagram_analytics_range"] = selected_range

    payload = st.session_state.get("instagram_analytics_payload", {}).get("data", {})
    compare = ChartComparison(host, (start_date, end_date), "instagram", "instagram/analytics", payload, params={"revenue_comparison": revenue_comparison})
    df = _daily_dataframe(payload.get("daily_rows", []))
    media_daily_df = _media_daily_dataframe(payload.get("media_daily_rows", []))
    media_df = _media_dataframe(payload.get("media_rows", []))
    hashtag_df = _hashtag_dataframe(payload.get("hashtag_rows", []))
    best_time = payload.get("best_time", {})
    best_time_df = _best_time_dataframe(best_time.get("rows", []) if isinstance(best_time, dict) else [])
    base_compare = compare
    revenue_compare = base_compare.for_section("revenue")
    revenue_payload = await revenue_compare.metrics_payload()
    await render_revenue_with_comparison(revenue_payload.get("revenue"), revenue_compare)
    compare = base_compare.for_section("account")
    payload = await compare.metrics_payload()
    st.markdown("## Account insights")
    _render_metrics(payload.get("metrics", {}))

    growth_figure = compare.figure(lambda data, dates: _build_growth_figure(_daily_dataframe(data.get("daily_rows", []))))
    engagement_figure = compare.figure(lambda data, dates: _build_engagement_figure(_daily_dataframe(data.get("daily_rows", []))))
    growth_figure.update_layout(height=440)
    engagement_figure.update_layout(height=440)
    for column, figure in zip(st.columns(2, gap="small"), [growth_figure, engagement_figure]):
        with column:
            with st.container(border=True):
                await compare.render(figure, width="stretch")

    composition_figure = _build_composition_figure(df)
    composition_figure.update_layout(height=380)
    with st.container(border=True):
        await compare.render(composition_figure, width="stretch")

    with st.container(border=True):
        _render_daily_table(df)

    compare = base_compare.for_section("media")
    payload = await compare.metrics_payload()
    st.markdown("## Media Insights")
    _render_media_metrics(payload.get("media_summary", {}))

    media_engagement_figure = compare.figure(lambda data, dates: _build_media_engagement_figure(_media_daily_dataframe(data.get("media_daily_rows", []))))
    media_type_figure = compare.figure(lambda data, dates: _build_media_type_figure(data.get("media_summary", {})))
    media_engagement_figure.update_layout(height=430)
    media_type_figure.update_layout(height=430)
    for column, figure in zip(st.columns(2, gap="small"), [media_engagement_figure, media_type_figure]):
        with column:
            with st.container(border=True):
                await compare.render(figure, width="stretch")

    top_media_figure = compare.figure(lambda data, dates: _build_top_media_figure(_media_dataframe(data.get("media_rows", []))))
    top_media_figure.update_layout(height=430)
    with st.container(border=True):
        await compare.render(top_media_figure, width="stretch")

    with st.container(border=True):
        _render_media_table(media_df)

    compare = base_compare.for_section("best_time")
    payload = await compare.metrics_payload()
    best_time = payload.get("best_time", {})
    st.markdown("## Best Time to Post")
    _render_best_time_metrics(best_time if isinstance(best_time, dict) else {})

    best_time_figure = _build_best_time_figure(best_time_df)
    best_time_figure.update_layout(height=430)
    with st.container(border=True):
        await compare.render(best_time_figure, width="stretch")

    with st.container(border=True):
        _render_best_time_table(best_time_df)

    compare = base_compare.for_section("hashtags")
    st.markdown("## Hashtag Insights")
    hashtag_figure = compare.figure(lambda data, dates: _build_hashtag_figure(_hashtag_dataframe(data.get("hashtag_rows", []))))
    hashtag_figure.update_layout(height=430)
    with st.container(border=True):
        await compare.render(hashtag_figure, width="stretch")

    with st.container(border=True):
        _render_hashtag_table(hashtag_df)
