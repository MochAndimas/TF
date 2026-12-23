"""Metric and table rendering for Facebook analytics."""

import pandas as pd
import streamlit as st

from streamlit_app.functions.metrics import _render_metric_with_growth, _campaign_format_growth


def _fmt_int(value) -> str:
    return f"{int(float(value or 0)):,.0f}"

def _fmt_float(value) -> str:
    return f"{float(value or 0):,.2f}"

def _fmt_pct(value) -> str:
    return f"{float(value or 0):,.2f}%"

def _fmt_ms_hours(value) -> str:
    return f"{float(value or 0) / 3_600_000:,.2f}h"

def _fmt_ms_duration(value) -> str:
    total_seconds = int(round(float(value or 0) / 1000))
    minutes, seconds = divmod(total_seconds, 60)
    if minutes >= 60:
        hours, minutes = divmod(minutes, 60)
        return f"{hours}h {minutes}m {seconds}s"
    if minutes:
        return f"{minutes}m {seconds}s"
    return f"{seconds}s"

def _render_metrics(metrics: dict[str, object]) -> None:
    current = metrics.get("current_period", {}).get("metrics", {})
    growth = metrics.get("growth_percentage", {})
    specs = [
        ("Total Page Fans", "page_fans"),
        ("New Followers", "page_fan_adds"),
        ("Unfollowers", "page_fan_removes"),
        ("Net Followers", "net_followers"),
        ("Organic Impressions", "organic_impressions"),
        ("Post Engagements", "post_engagements"),
        ("Engagement Rate", "engagement_rate"),
        ("Reactions", "total_reactions"),
        ("Video Views", "video_views"),
        ("Video Watch Hours", "video_view_time"),
        ("Page Views", "page_views"),
    ]
    for row_start in range(0, len(specs), 5):
        row_specs = specs[row_start : row_start + 5]
        columns = st.columns(len(row_specs), gap="small")
        for column, (label, key) in zip(columns, row_specs):
            with column:
                with st.container(border=True):
                    growth_value = growth.get(key, 0.0)
                    if key == "engagement_rate":
                        value = _fmt_pct(current.get(key))
                    elif key == "video_view_time":
                        value = _fmt_ms_hours(current.get(key))
                    else:
                        value = _fmt_int(current.get(key))
                    _render_metric_with_growth(st,
                        label,
                        value,
                        delta=_campaign_format_growth(growth_value, metrics),
                        delta_color="off" if growth_value == 0 else ("inverse" if key == "page_fan_removes" else "normal"),
                    )

def _render_daily_table(df: pd.DataFrame) -> None:
    st.markdown("### Daily Facebook Metrics")
    if df.empty:
        st.info("No Facebook Page data for selected date range.")
        return
    columns = {
        "date": "Date",
        "page_fans": "Total Fans",
        "page_fan_adds": "New Followers",
        "page_fan_removes": "Unfollowers",
        "net_followers": "Net Followers",
        "organic_impressions": "Organic Impressions",
        "post_engagements": "Post Engagements",
        "engagement_rate": "Engagement Rate",
        "total_reactions": "Reactions",
        "video_views": "Video Views",
        "video_view_time": "Video Watch Hours (h)",
        "page_views": "Page Views",
    }
    st.dataframe(
        df.assign(video_view_time=df["video_view_time"] / 3_600_000)[list(columns)].rename(columns=columns),
        width="stretch",
        hide_index=True,
        column_config={
            "Date": st.column_config.DateColumn("Date"),
            "Total Fans": st.column_config.NumberColumn("Total Fans", format="%d"),
            "New Followers": st.column_config.NumberColumn("New Followers", format="%d"),
            "Unfollowers": st.column_config.NumberColumn("Unfollowers", format="%d"),
            "Net Followers": st.column_config.NumberColumn("Net Followers", format="%d"),
            "Organic Impressions": st.column_config.NumberColumn("Organic Impressions", format="%d"),
            "Post Engagements": st.column_config.NumberColumn("Post Engagements", format="%d"),
            "Engagement Rate": st.column_config.NumberColumn("Engagement Rate", format="%.2f%%"),
            "Reactions": st.column_config.NumberColumn("Reactions", format="%d"),
            "Video Views": st.column_config.NumberColumn("Video Views", format="%d"),
            "Video Watch Hours (h)": st.column_config.NumberColumn("Video Watch Hours (h)", format="%.2f h"),
            "Page Views": st.column_config.NumberColumn("Page Views", format="%d"),
        },
    )

def _render_media_metrics(summary: dict[str, object]) -> None:
    specs = [
        ("Posts", "post_count", _fmt_int(summary.get("post_count"))),
        ("Media Engagement", "total_engagement", _fmt_int(summary.get("total_engagement"))),
        ("Engagement Rate", "engagement_rate", _fmt_pct(summary.get("engagement_rate"))),
        ("Reactions", "total_reactions", _fmt_int(summary.get("total_reactions"))),
        ("Post Clicks", "post_clicks", _fmt_int(summary.get("post_clicks"))),
        ("Media Views", "post_media_view", _fmt_int(summary.get("post_media_view"))),
        ("Video Views", "post_video_views", _fmt_int(summary.get("post_video_views"))),
        ("Video Watch Hours", "post_video_view_time", _fmt_ms_hours(summary.get("post_video_view_time"))),
        ("Avg Watch Time", "post_video_avg_time_watched", _fmt_ms_duration(summary.get("post_video_avg_time_watched"))),
        ("Avg Video Length", "post_video_length", _fmt_ms_duration(summary.get("post_video_length"))),
        ("Avg Engagement", "avg_engagement_per_post", _fmt_float(summary.get("avg_engagement_per_post"))),
    ]
    for row_start in range(0, len(specs), 4):
        row_specs = specs[row_start : row_start + 4]
        for column, (label, key, value) in zip(st.columns(len(row_specs), gap="small"), row_specs):
            with column:
                with st.container(border=True):
                    change = summary.get("growth_percentage", {}).get(key)
                    _render_metric_with_growth(
                        st, label, value, delta=_campaign_format_growth(change, summary),
                        delta_color="off" if change is None or change == 0 else "normal",
                    )

def _render_media_table(df: pd.DataFrame) -> None:
    st.markdown("### Top Facebook Media")
    if df.empty:
        st.info("No Facebook media data for selected date range.")
        return
    display_df = df[
        [
            "date",
            "post_type",
            "message",
            "total_engagement",
            "engagement_rate",
            "total_reactions",
            "comments",
            "shares",
            "post_clicks",
            "post_media_view",
            "post_video_views",
            "post_video_view_time",
            "post_video_avg_time_watched",
            "post_video_length",
            "permalink_url",
        ]
    ].copy()
    display_df["message"] = display_df["message"].str.slice(0, 160)
    display_df["post_video_view_time"] = display_df["post_video_view_time"] / 3_600_000
    display_df["post_video_avg_time_watched"] = display_df["post_video_avg_time_watched"].map(_fmt_ms_duration)
    display_df["post_video_length"] = display_df["post_video_length"].map(_fmt_ms_duration)
    display_df = display_df.rename(
        columns={
            "date": "Date",
            "post_type": "Post Type",
            "message": "Post",
            "total_engagement": "Engagement",
            "engagement_rate": "Engagement Rate",
            "total_reactions": "Reactions",
            "comments": "Comments",
            "shares": "Shares",
            "post_clicks": "Clicks",
            "post_media_view": "Media Views",
            "post_video_views": "Video Views",
            "post_video_view_time": "Video Watch Hours (h)",
            "post_video_avg_time_watched": "Avg Watch Time",
            "post_video_length": "Video Length",
            "permalink_url": "Permalink",
        }
    )
    st.dataframe(
        display_df,
        width="stretch",
        hide_index=True,
        column_config={
            "Date": st.column_config.DateColumn("Date"),
            "Post Type": st.column_config.TextColumn("Post Type"),
            "Post": st.column_config.TextColumn("Post", width="large"),
            "Permalink": st.column_config.LinkColumn("Permalink"),
            "Engagement": st.column_config.NumberColumn("Engagement", format="%d"),
            "Engagement Rate": st.column_config.NumberColumn("Engagement Rate", format="%.2f%%"),
            "Reactions": st.column_config.NumberColumn("Reactions", format="%d"),
            "Comments": st.column_config.NumberColumn("Comments", format="%d"),
            "Shares": st.column_config.NumberColumn("Shares", format="%d"),
            "Clicks": st.column_config.NumberColumn("Clicks", format="%d"),
            "Media Views": st.column_config.NumberColumn("Media Views", format="%d"),
            "Video Views": st.column_config.NumberColumn("Video Views", format="%d"),
            "Video Watch Hours (h)": st.column_config.NumberColumn("Video Watch Hours (h)", format="%.2f h"),
            "Avg Watch Time": st.column_config.TextColumn("Avg Watch Time"),
            "Video Length": st.column_config.TextColumn("Video Length"),
        },
    )
