"""Metric and table rendering for Instagram analytics."""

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
    current_metrics = metrics.get("current_period", {}).get("metrics", {})
    growth_metrics = metrics.get("growth_percentage", {})
    metric_specs = [
        ("Total Followers", "total_followers", _fmt_int(current_metrics.get("total_followers"))),
        ("New Followers", "new_followers", _fmt_int(current_metrics.get("new_followers"))),
        ("Unfollowers", "unfollowers", _fmt_int(current_metrics.get("unfollowers"))),
        ("Total Engagement", "total_engagement", _fmt_int(current_metrics.get("total_engagement"))),
        ("Engagement Rate", "engagement_rate", _fmt_pct(current_metrics.get("engagement_rate"))),
        ("Likes", "likes", _fmt_int(current_metrics.get("likes"))),
        ("Comments", "comments", _fmt_int(current_metrics.get("comments"))),
        ("Shares", "shares", _fmt_int(current_metrics.get("shares"))),
        ("Saves", "saves", _fmt_int(current_metrics.get("saves"))),
        ("Engagement / New Follower", "engagement_per_new_follower", _fmt_float(current_metrics.get("engagement_per_new_follower"))),
    ]
    for row_start in range(0, len(metric_specs), 5):
        row_specs = metric_specs[row_start : row_start + 5]
        columns = st.columns(len(row_specs), gap="small")
        for column, (label, key, value) in zip(columns, row_specs):
            with column:
                with st.container(border=True):
                    growth_value = growth_metrics.get(key, 0.0)
                    _render_metric_with_growth(st,
                        label,
                        value,
                        delta=_campaign_format_growth(growth_value, metrics),
                        delta_color="off" if growth_value == 0 else "normal",
                    )

def _render_media_metrics(media_summary: dict[str, object]) -> None:
    totals = media_summary.get("totals", {}) if isinstance(media_summary, dict) else {}
    metric_specs = [
        ("Media", "media_count", _fmt_int(totals.get("media_count"))),
        ("Feed Posts", "feed_count", _fmt_int(totals.get("feed_count"))),
        ("Reels", "reels_count", _fmt_int(totals.get("reels_count"))),
        ("Media Engagement", "total_engagement", _fmt_int(totals.get("total_engagement"))),
        ("Engagement Rate", "engagement_rate", _fmt_pct(totals.get("engagement_rate"))),
        ("Media Reach", "reach", _fmt_int(totals.get("reach"))),
        ("Views", "views", _fmt_int(totals.get("views"))),
        ("Reels Watch Hours", "reels_watch_time", _fmt_ms_hours(totals.get("reels_watch_time"))),
        ("Avg Reels Watch Time", "reels_avg_watch_time", _fmt_ms_duration(totals.get("reels_avg_watch_time"))),
        ("Profile Visits", "profile_visits", _fmt_int(totals.get("profile_visits"))),
        ("Followers Gained", "follows", _fmt_int(totals.get("follows"))),
        ("Avg Engagement", "avg_engagement_per_media", _fmt_float(totals.get("avg_engagement_per_media"))),
    ]
    for row_start in range(0, len(metric_specs), 5):
        row_specs = metric_specs[row_start : row_start + 5]
        columns = st.columns(len(row_specs), gap="small")
        for column, (label, key, value) in zip(columns, row_specs):
            with column:
                with st.container(border=True):
                    change = media_summary.get("growth_percentage", {}).get(key)
                    _render_metric_with_growth(
                        st, label, value, delta=_campaign_format_growth(change, media_summary),
                        delta_color="off" if change is None or change == 0 else "normal",
                    )

def _render_best_time_metrics(best_time: dict[str, object]) -> None:
    summary = best_time.get("summary", {}) if isinstance(best_time, dict) else {}
    metric_specs = [
        ("Best Day", summary.get("best_day") or "-"),
        ("Best Hour", summary.get("best_hour") or "-"),
        ("Best Slot", summary.get("best_slot") or "-"),
        ("Slot Posts", _fmt_int(summary.get("best_slot_post_count"))),
        ("Slot Engagement Rate", _fmt_pct(summary.get("best_slot_engagement_rate"))),
        ("Slot Avg Engagement", _fmt_float(summary.get("best_slot_avg_engagement"))),
    ]
    for row_start in range(0, len(metric_specs), 3):
        row_specs = metric_specs[row_start : row_start + 3]
        columns = st.columns(len(row_specs), gap="small")
        for column, (label, value) in zip(columns, row_specs):
            with column:
                with st.container(border=True):
                    st.metric(label, value)

def _render_daily_table(df: pd.DataFrame) -> None:
    st.markdown("### Daily Instagram Metrics")
    if df.empty:
        st.info("No Instagram data for selected date range.")
        return

    display_df = df.rename(
        columns={
            "date": "Date",
            "total_followers": "Total Followers",
            "new_followers": "New Followers",
            "unfollowers": "Unfollowers",
            "total_engagement": "Total Engagement",
            "engagement_rate": "Engagement Rate",
            "likes": "Likes",
            "comments": "Comments",
            "shares": "Shares",
            "saves": "Saves",
        }
    )
    st.dataframe(
        display_df,
        width="stretch",
        hide_index=True,
        column_config={
            "Date": st.column_config.DateColumn("Date"),
            "Total Followers": st.column_config.NumberColumn("Total Followers", format="%d"),
            "New Followers": st.column_config.NumberColumn("New Followers", format="%d"),
            "Unfollowers": st.column_config.NumberColumn("Unfollowers", format="%d"),
            "Total Engagement": st.column_config.NumberColumn("Total Engagement", format="%d"),
            "Engagement Rate": st.column_config.NumberColumn("Engagement Rate", format="%.2f%%"),
            "Likes": st.column_config.NumberColumn("Likes", format="%d"),
            "Comments": st.column_config.NumberColumn("Comments", format="%d"),
            "Shares": st.column_config.NumberColumn("Shares", format="%d"),
            "Saves": st.column_config.NumberColumn("Saves", format="%d"),
        },
    )

def _render_best_time_table(df: pd.DataFrame) -> None:
    st.markdown("### Best Time Detail")
    if df.empty:
        st.info("No post timing data for selected date range.")
        return

    display_df = df[
        [
            "day_of_week",
            "hour_label",
            "post_count",
            "engagement_rate",
            "avg_engagement",
            "total_engagement",
            "avg_reach",
            "avg_views",
            "reach",
            "views",
        ]
    ].copy()
    display_df = display_df.rename(
        columns={
            "day_of_week": "Day",
            "hour_label": "Hour",
            "post_count": "Posts",
            "engagement_rate": "Engagement Rate",
            "avg_engagement": "Avg Engagement",
            "total_engagement": "Total Engagement",
            "avg_reach": "Avg Reach",
            "avg_views": "Avg Views",
            "reach": "Reach",
            "views": "Views",
        }
    )
    st.dataframe(
        display_df,
        width="stretch",
        hide_index=True,
        column_config={
            "Day": st.column_config.TextColumn("Day"),
            "Hour": st.column_config.TextColumn("Hour"),
            "Posts": st.column_config.NumberColumn("Posts", format="%d"),
            "Engagement Rate": st.column_config.NumberColumn("Engagement Rate", format="%.2f%%"),
            "Avg Engagement": st.column_config.NumberColumn("Avg Engagement", format="%.2f"),
            "Total Engagement": st.column_config.NumberColumn("Total Engagement", format="%d"),
            "Avg Reach": st.column_config.NumberColumn("Avg Reach", format="%.2f"),
            "Avg Views": st.column_config.NumberColumn("Avg Views", format="%.2f"),
            "Reach": st.column_config.NumberColumn("Reach", format="%d"),
            "Views": st.column_config.NumberColumn("Views", format="%d"),
        },
    )

def _render_hashtag_table(df: pd.DataFrame) -> None:
    st.markdown("### Hashtag Performance")
    if df.empty:
        st.info("No hashtags found in selected media captions.")
        return

    display_df = df[
        [
            "hashtag",
            "post_count",
            "total_engagement",
            "engagement_rate",
            "avg_engagement_per_post",
            "likes",
            "comments",
            "shares",
            "saves",
            "reach",
            "views",
            "profile_visits",
            "follows",
        ]
    ].copy()
    display_df = display_df.rename(
        columns={
            "hashtag": "Hashtag",
            "post_count": "Posts",
            "total_engagement": "Engagement",
            "engagement_rate": "Engagement Rate",
            "avg_engagement_per_post": "Avg Engagement/Post",
            "likes": "Likes",
            "comments": "Comments",
            "shares": "Shares",
            "saves": "Saves",
            "reach": "Reach",
            "views": "Views",
            "profile_visits": "Profile Visits",
            "follows": "Followers Gained",
        }
    )
    st.dataframe(
        display_df,
        width="stretch",
        hide_index=True,
        column_config={
            "Hashtag": st.column_config.TextColumn("Hashtag"),
            "Posts": st.column_config.NumberColumn("Posts", format="%d"),
            "Engagement": st.column_config.NumberColumn("Engagement", format="%d"),
            "Engagement Rate": st.column_config.NumberColumn("Engagement Rate", format="%.2f%%"),
            "Avg Engagement/Post": st.column_config.NumberColumn("Avg Engagement/Post", format="%.2f"),
            "Likes": st.column_config.NumberColumn("Likes", format="%d"),
            "Comments": st.column_config.NumberColumn("Comments", format="%d"),
            "Shares": st.column_config.NumberColumn("Shares", format="%d"),
            "Saves": st.column_config.NumberColumn("Saves", format="%d"),
            "Reach": st.column_config.NumberColumn("Reach", format="%d"),
            "Views": st.column_config.NumberColumn("Views", format="%d"),
            "Profile Visits": st.column_config.NumberColumn("Profile Visits", format="%d"),
            "Followers Gained": st.column_config.NumberColumn("Followers Gained", format="%d"),
        },
    )

def _render_media_table(df: pd.DataFrame) -> None:
    st.markdown("### Top Instagram Media")
    if df.empty:
        st.info("No post/reels media data for selected date range.")
        return

    display_df = df[
        [
            "date",
            "media_product_type",
            "media_type",
            "caption",
            "total_engagement",
            "engagement_rate",
            "likes",
            "comments",
            "shares",
            "saves",
            "reach",
            "views",
            "reels_watch_time",
            "reels_avg_watch_time",
            "profile_visits",
            "follows",
            "permalink",
        ]
    ].copy()
    display_df["caption"] = display_df["caption"].str.slice(0, 140)
    display_df["reels_watch_time"] = display_df["reels_watch_time"] / 3_600_000
    display_df["reels_avg_watch_time"] = display_df["reels_avg_watch_time"].map(_fmt_ms_duration)
    display_df = display_df.rename(
        columns={
            "date": "Date",
            "media_product_type": "Product",
            "media_type": "Type",
            "caption": "Caption",
            "total_engagement": "Engagement",
            "engagement_rate": "Engagement Rate",
            "likes": "Likes",
            "comments": "Comments",
            "shares": "Shares",
            "saves": "Saves",
            "reach": "Reach",
            "views": "Views",
            "reels_watch_time": "Reels Watch Hours (h)",
            "reels_avg_watch_time": "Avg Reels Watch Time",
            "profile_visits": "Profile Visits",
            "follows": "Followers Gained",
            "permalink": "Permalink",
        }
    )
    st.dataframe(
        display_df,
        width="stretch",
        hide_index=True,
        column_config={
            "Date": st.column_config.DateColumn("Date"),
            "Caption": st.column_config.TextColumn("Caption", width="large"),
            "Permalink": st.column_config.LinkColumn("Permalink"),
            "Engagement": st.column_config.NumberColumn("Engagement", format="%d"),
            "Engagement Rate": st.column_config.NumberColumn("Engagement Rate", format="%.2f%%"),
            "Likes": st.column_config.NumberColumn("Likes", format="%d"),
            "Comments": st.column_config.NumberColumn("Comments", format="%d"),
            "Shares": st.column_config.NumberColumn("Shares", format="%d"),
            "Saves": st.column_config.NumberColumn("Saves", format="%d"),
            "Reach": st.column_config.NumberColumn("Reach", format="%d"),
            "Views": st.column_config.NumberColumn("Views", format="%d"),
            "Reels Watch Hours (h)": st.column_config.NumberColumn("Reels Watch Hours (h)", format="%.2f h"),
            "Avg Reels Watch Time": st.column_config.TextColumn("Avg Reels Watch Time"),
            "Profile Visits": st.column_config.NumberColumn("Profile Visits", format="%d"),
            "Followers Gained": st.column_config.NumberColumn("Followers Gained", format="%d"),
        },
    )
