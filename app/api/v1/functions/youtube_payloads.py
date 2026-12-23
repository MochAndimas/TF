"""Youtube analytics summaries and payload rows."""

from __future__ import annotations

import pandas as pd


def _daily_summary(df: pd.DataFrame) -> dict[str, object]:
    metric_keys = [
        "views",
        "watch_hours",
        "subscribers_gained",
        "subscribers_lost",
        "net_subscribers",
        "likes",
        "comments",
        "shares",
        "total_engagement",
        "average_view_duration",
    ]
    if df.empty:
        current = {key: 0 for key in metric_keys}
        current["watch_hours"] = 0.0
        current["average_view_duration"] = 0.0
        return {"current_period": {"metrics": current}, "growth_percentage": {key: 0.0 for key in metric_keys}}

    current = {
        "views": int(df["views"].sum()),
        "watch_hours": round(float(df["watch_hours"].sum()), 2),
        "subscribers_gained": int(df["subscribers_gained"].sum()),
        "subscribers_lost": int(df["subscribers_lost"].sum()),
        "net_subscribers": int(df["net_subscribers"].sum()),
        "likes": int(df["likes"].sum()),
        "comments": int(df["comments"].sum()),
        "shares": int(df["shares"].sum()),
        "total_engagement": int(df["total_engagement"].sum()),
        "average_view_duration": round(float(df["average_view_duration"].mean()), 2),
    }
    return {"current_period": {"metrics": current}}


def _media_summary(df: pd.DataFrame) -> dict[str, object]:
    if df.empty:
        totals = {
            "video_count": 0,
            "views": 0,
            "watch_hours": 0.0,
            "average_view_percentage": 0.0,
            "likes": 0,
            "comments": 0,
            "shares": 0,
            "subscribers_gained": 0,
            "total_engagement": 0,
            "avg_engagement_per_video": 0.0,
        }
        return {"totals": totals, "by_type": []}

    video_count = int(df["video_id"].nunique())
    total_engagement = int(df["total_engagement"].sum())
    totals = {
        "video_count": video_count,
        "views": int(df["views"].sum()),
        "watch_hours": round(float(df["watch_hours"].sum()), 2),
        "average_view_percentage": round(float(df["average_view_percentage"].mean()), 2),
        "likes": int(df["likes"].sum()),
        "comments": int(df["comments"].sum()),
        "shares": int(df["shares"].sum()),
        "subscribers_gained": int(df["subscribers_gained"].sum()),
        "total_engagement": total_engagement,
        "avg_engagement_per_video": round(total_engagement / video_count, 2) if video_count else 0.0,
    }
    grouped = (
        df.groupby("content_type", as_index=False)
        .agg(
            video_count=("video_id", "nunique"),
            views=("views", "sum"),
            watch_hours=("watch_hours", "sum"),
            average_view_percentage=("average_view_percentage", "mean"),
            likes=("likes", "sum"),
            comments=("comments", "sum"),
            shares=("shares", "sum"),
            subscribers_gained=("subscribers_gained", "sum"),
            total_engagement=("total_engagement", "sum"),
        )
        .sort_values("content_type")
    )
    grouped["watch_hours"] = grouped["watch_hours"].round(2)
    grouped["average_view_percentage"] = grouped["average_view_percentage"].round(2)
    grouped["avg_engagement_per_video"] = grouped.apply(
        lambda row: round(float(row["total_engagement"]) / float(row["video_count"]), 2)
        if float(row["video_count"]) else 0.0,
        axis=1,
    )
    return {"totals": totals, "by_type": grouped.to_dict(orient="records")}


def _rows_payload(df: pd.DataFrame) -> list[dict[str, object]]:
    if df.empty:
        return []
    rows = df.copy()
    rows["date"] = rows["date"].astype(str)
    return rows.to_dict(orient="records")


def _media_daily_payload(df: pd.DataFrame) -> list[dict[str, object]]:
    if df.empty:
        return []
    grouped = (
        df.groupby(["date", "content_type"], as_index=False)
        .agg(
            video_count=("video_id", "nunique"),
            views=("views", "sum"),
            watch_hours=("watch_hours", "sum"),
            likes=("likes", "sum"),
            comments=("comments", "sum"),
            shares=("shares", "sum"),
            subscribers_gained=("subscribers_gained", "sum"),
            total_engagement=("total_engagement", "sum"),
        )
        .sort_values(["date", "content_type"])
    )
    grouped["watch_hours"] = grouped["watch_hours"].round(2)
    grouped["date"] = grouped["date"].astype(str)
    return grouped.to_dict(orient="records")


def _media_rows_payload(df: pd.DataFrame) -> list[dict[str, object]]:
    if df.empty:
        return []
    rows = df.sort_values(["views", "total_engagement", "date"], ascending=[False, False, False]).copy()
    rows["date"] = rows["date"].astype(str)
    rows["published_at"] = rows["published_at"].dt.strftime("%Y-%m-%d %H:%M:%S").fillna("")
    return rows.to_dict(orient="records")
