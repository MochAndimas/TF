"""Metric and table rendering for TikTok analytics."""

import pandas as pd
import streamlit as st

from streamlit_app.functions.metrics import _render_metric_with_growth, _campaign_format_growth



def _fmt_int(value) -> str:
    return f"{int(float(value or 0)):,.0f}"


def _fmt_float(value) -> str:
    return f"{float(value or 0):,.2f}"


def _fmt_pct(value) -> str:
    return f"{float(value or 0):,.2f}%"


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
        ("Followers Snapshot", "followers_snapshot", _fmt_int(current.get("followers_snapshot"))),
        ("Total Likes", "total_likes", _fmt_int(current.get("total_likes"))),
        ("Video Count", "video_count", _fmt_int(current.get("video_count"))),
        ("Views / Plays", "views", _fmt_int(current.get("views"))),
        ("Engagement", "engagement", _fmt_int(current.get("engagement"))),
        ("Engagement Rate", "engagement_rate", _fmt_pct(current.get("engagement_rate"))),
        ("Likes", "likes", _fmt_int(current.get("likes"))),
        ("Comments", "comments", _fmt_int(current.get("comments"))),
        ("Shares", "shares", _fmt_int(current.get("shares"))),
    ]
    for row_start in range(0, len(specs), 3):
        row_specs = specs[row_start : row_start + 3]
        columns = st.columns(len(row_specs), gap="small")
        for column, (label, key, value) in zip(columns, row_specs):
            with column:
                with st.container(border=True):
                    growth_value = growth.get(key, 0.0)
                    _render_metric_with_growth(st,
                        label,
                        value,
                        delta=_campaign_format_growth(growth_value, metrics),
                        delta_color="off" if growth_value == 0 else "normal",
                    )


def _render_daily_table(df: pd.DataFrame) -> None:
    st.markdown("### Daily TikTok Account Snapshot")
    if df.empty:
        st.info("No TikTok account snapshot data for selected date range.")
        return
    display_df = df[
        [
            "date",
            "followers_snapshot",
            "total_likes",
            "video_count",
            "views",
            "likes",
            "comments",
            "shares",
            "engagement",
            "engagement_rate",
        ]
    ].rename(
        columns={
            "date": "Date",
            "followers_snapshot": "Followers Snapshot",
            "total_likes": "Total Likes",
            "video_count": "Video Count",
            "views": "Views / Plays",
            "likes": "Likes",
            "comments": "Comments",
            "shares": "Shares",
            "engagement": "Engagement",
            "engagement_rate": "Engagement Rate",
        }
    )
    st.dataframe(
        display_df,
        width="stretch",
        hide_index=True,
        column_config={
            "Date": st.column_config.DateColumn("Date"),
            "Engagement Rate": st.column_config.NumberColumn("Engagement Rate", format="%.2f%%"),
        },
    )


def _render_media_metrics(summary: dict[str, object]) -> None:
    specs = [
        ("Videos", "video_count", _fmt_int(summary.get("video_count"))),
        ("Views / Plays", "views", _fmt_int(summary.get("views"))),
        ("Media Engagement", "engagement", _fmt_int(summary.get("engagement"))),
        ("Engagement Rate", "engagement_rate", _fmt_pct(summary.get("engagement_rate"))),
        ("Likes", "likes", _fmt_int(summary.get("likes"))),
        ("Comments", "comments", _fmt_int(summary.get("comments"))),
        ("Shares", "shares", _fmt_int(summary.get("shares"))),
        ("Avg Views / Video", "avg_views_per_video", _fmt_float(summary.get("avg_views_per_video"))),
        ("Avg Engagement / Video", "avg_engagement_per_video", _fmt_float(summary.get("avg_engagement_per_video"))),
    ]
    for row_start in range(0, len(specs), 3):
        row_specs = specs[row_start : row_start + 3]
        columns = st.columns(len(row_specs), gap="small")
        for column, (label, key, value) in zip(columns, row_specs):
            with column:
                with st.container(border=True):
                    change = summary.get("growth_percentage", {}).get(key)
                    _render_metric_with_growth(
                        st, label, value, delta=_campaign_format_growth(change, summary),
                        delta_color="off" if change is None or change == 0 else "normal",
                    )


def _render_media_table(df: pd.DataFrame) -> None:
    st.markdown("### Top TikTok Videos")
    if df.empty:
        st.info("No TikTok video data for selected date range.")
        return

    display_df = df[
        [
            "date",
            "description",
            "duration",
            "views",
            "engagement",
            "engagement_rate",
            "likes",
            "comments",
            "shares",
            "permalink",
        ]
    ].copy()
    display_df["description"] = display_df["description"].str.slice(0, 160)
    display_df["duration"] = display_df["duration"].map(_fmt_duration)
    display_df = display_df.rename(
        columns={
            "date": "Upload Date",
            "description": "Video",
            "duration": "Duration",
            "views": "Views / Plays",
            "engagement": "Engagement",
            "engagement_rate": "Engagement Rate",
            "likes": "Likes",
            "comments": "Comments",
            "shares": "Shares",
            "permalink": "Permalink",
        }
    )
    st.dataframe(
        display_df,
        width="stretch",
        hide_index=True,
        column_config={
            "Upload Date": st.column_config.DateColumn("Upload Date"),
            "Video": st.column_config.TextColumn("Video", width="large"),
            "Permalink": st.column_config.LinkColumn("Permalink"),
            "Engagement Rate": st.column_config.NumberColumn("Engagement Rate", format="%.2f%%"),
        },
    )
