"""Metric and table rendering for YouTube analytics."""

import pandas as pd
import streamlit as st

from streamlit_app.functions.metrics import _render_metric_with_growth, _campaign_format_growth


def _fmt_int(value) -> str:
    return f"{int(float(value or 0)):,.0f}"


def _fmt_float(value) -> str:
    return f"{float(value or 0):,.2f}"


def _fmt_hours(value) -> str:
    return f"{float(value or 0):,.2f} h"


def _fmt_duration(seconds) -> str:
    total_seconds = int(float(seconds or 0))
    minutes, remaining_seconds = divmod(total_seconds, 60)
    if minutes >= 60:
        hours, minutes = divmod(minutes, 60)
        return f"{hours}h {minutes}m {remaining_seconds}s"
    return f"{minutes}m {remaining_seconds}s"


def _render_metrics(metrics: dict[str, object]) -> None:
    current = metrics.get("current_period", {}).get("metrics", {})
    growth = metrics.get("growth_percentage", {})
    specs = [
        ("Views", "views", _fmt_int(current.get("views"))),
        ("Watch Hours", "watch_hours", _fmt_hours(current.get("watch_hours"))),
        ("Subscribers Gained", "subscribers_gained", _fmt_int(current.get("subscribers_gained"))),
        ("Subscribers Lost", "subscribers_lost", _fmt_int(current.get("subscribers_lost"))),
        ("Net Subscribers", "net_subscribers", _fmt_int(current.get("net_subscribers"))),
        ("Total Engagement", "total_engagement", _fmt_int(current.get("total_engagement"))),
        ("Likes", "likes", _fmt_int(current.get("likes"))),
        ("Comments", "comments", _fmt_int(current.get("comments"))),
        ("Avg View Duration", "average_view_duration", _fmt_duration(current.get("average_view_duration"))),
    ]
    for row_start in range(0, len(specs), 3):
        columns = st.columns(3, gap="small")
        for column, (label, key, value) in zip(columns, specs[row_start : row_start + 3]):
            with column:
                with st.container(border=True):
                    growth_value = growth.get(key, 0.0)
                    _render_metric_with_growth(st,
                        label,
                        value,
                        delta=_campaign_format_growth(growth_value, metrics),
                        delta_color="off" if growth_value == 0 else ("inverse" if key == "subscribers_lost" else "normal"),
                    )


def _render_daily_table(df: pd.DataFrame) -> None:
    st.markdown("### Daily YouTube Metrics")
    if df.empty:
        st.info("No YouTube daily data for selected date range.")
        return

    display_df = df[
        [
            "date",
            "views",
            "watch_hours",
            "subscribers_gained",
            "subscribers_lost",
            "net_subscribers",
            "likes",
            "comments",
            "shares",
            "average_view_duration",
        ]
    ].rename(
        columns={
            "date": "Date",
            "views": "Views",
            "watch_hours": "Watch Hours",
            "subscribers_gained": "Subscribers Gained",
            "subscribers_lost": "Subscribers Lost",
            "net_subscribers": "Net Subscribers",
            "likes": "Likes",
            "comments": "Comments",
            "shares": "Shares",
            "average_view_duration": "Avg View Duration (sec)",
        }
    )
    st.dataframe(
        display_df,
        width="stretch",
        hide_index=True,
        column_config={
            "Date": st.column_config.DateColumn("Date"),
            "Watch Hours": st.column_config.NumberColumn("Watch Hours", format="%.2f h"),
            "Avg View Duration (sec)": st.column_config.NumberColumn("Avg View Duration (sec)", format="%.0f"),
        },
    )


def _render_media_metrics(summary: dict[str, object]) -> None:
    totals = summary.get("totals", {}) if isinstance(summary, dict) else {}
    specs = [
        ("Content", "video_count", _fmt_int(totals.get("video_count"))),
        ("Views", "views", _fmt_int(totals.get("views"))),
        ("Watch Hours", "watch_hours", _fmt_hours(totals.get("watch_hours"))),
        ("Avg % Viewed", "average_view_percentage", f"{_fmt_float(totals.get('average_view_percentage'))}%"),
        ("Media Engagement", "total_engagement", _fmt_int(totals.get("total_engagement"))),
        ("Subscribers Gained", "subscribers_gained", _fmt_int(totals.get("subscribers_gained"))),
        ("Avg Engagement", "avg_engagement_per_video", _fmt_float(totals.get("avg_engagement_per_video"))),
    ]
    for row_specs, count in [(specs[:4], 4), (specs[4:], 3)]:
        columns = st.columns(count, gap="small")
        for column, (label, key, value) in zip(columns, row_specs):
            with column:
                with st.container(border=True):
                    change = summary.get("growth_percentage", {}).get(key)
                    _render_metric_with_growth(
                        st, label, value, delta=_campaign_format_growth(change, summary),
                        delta_color="off" if change is None or change == 0 else "normal",
                    )


def _render_media_table(df: pd.DataFrame) -> None:
    st.markdown("### Top YouTube Content")
    if df.empty:
        st.info("No YouTube media data for selected date range.")
        return

    display_df = df[
        [
            "date",
            "content_type",
            "title",
            "views",
            "watch_hours",
            "average_view_percentage",
            "likes",
            "comments",
            "shares",
            "subscribers_gained",
            "permalink",
        ]
    ].copy()
    display_df["title"] = display_df["title"].str.slice(0, 160)
    display_df = display_df.rename(
        columns={
            "date": "Published Date",
            "content_type": "Content Type",
            "title": "Title",
            "views": "Views",
            "watch_hours": "Watch Hours",
            "average_view_percentage": "Avg % Viewed",
            "likes": "Likes",
            "comments": "Comments",
            "shares": "Shares",
            "subscribers_gained": "Subscribers Gained",
            "permalink": "Permalink",
        }
    )
    st.dataframe(
        display_df,
        width="stretch",
        hide_index=True,
        column_config={
            "Published Date": st.column_config.DateColumn("Published Date"),
            "Title": st.column_config.TextColumn("Title", width="large"),
            "Permalink": st.column_config.LinkColumn("Permalink"),
            "Watch Hours": st.column_config.NumberColumn("Watch Hours", format="%.2f h"),
            "Avg % Viewed": st.column_config.NumberColumn("Avg % Viewed", format="%.2f%%"),
        },
    )
