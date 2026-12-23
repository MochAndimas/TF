"""Tiktok analytics summaries and payload rows."""

from __future__ import annotations

import pandas as pd


def _safe_percentage(numerator: float, denominator: float) -> float:
    return round((numerator / denominator) * 100, 2) if denominator else 0.0


def _snapshot_summary(df: pd.DataFrame) -> dict[str, object]:
    metric_keys = [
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
    if df.empty:
        current = {key: 0 for key in metric_keys}
        current["engagement_rate"] = 0.0
        return {"current_period": {"metrics": current}, "growth_percentage": {key: 0.0 for key in metric_keys}}

    sorted_df = df.sort_values("date").copy()
    latest = sorted_df.iloc[-1]
    current = {
        "followers_snapshot": int(latest["followers_snapshot"]),
        "total_likes": int(latest["total_likes"]),
        "video_count": int(latest["video_count"]),
        "views": int(latest["views"]),
        "likes": int(latest["likes"]),
        "comments": int(latest["comments"]),
        "shares": int(latest["shares"]),
        "engagement": int(latest["engagement"]),
        "engagement_rate": round(float(latest["engagement_rate"]), 2),
    }

    return {"current_period": {"metrics": current}}


def _media_summary(df: pd.DataFrame) -> dict[str, object]:
    if df.empty:
        return {
            "video_count": 0,
            "views": 0,
            "likes": 0,
            "comments": 0,
            "shares": 0,
            "engagement": 0,
            "engagement_rate": 0.0,
            "avg_engagement_per_video": 0.0,
            "avg_views_per_video": 0.0,
        }
    video_count = int(df["video_id"].nunique())
    engagement = int(df["engagement"].sum())
    views = int(df["views"].sum())
    return {
        "video_count": video_count,
        "views": views,
        "likes": int(df["likes"].sum()),
        "comments": int(df["comments"].sum()),
        "shares": int(df["shares"].sum()),
        "engagement": engagement,
        "engagement_rate": _safe_percentage(float(engagement), float(views)),
        "avg_engagement_per_video": round(engagement / video_count, 2) if video_count else 0.0,
        "avg_views_per_video": round(views / video_count, 2) if video_count else 0.0,
    }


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
        df.groupby("date", as_index=False)
        .agg(
            video_count=("video_id", "nunique"),
            views=("views", "sum"),
            likes=("likes", "sum"),
            comments=("comments", "sum"),
            shares=("shares", "sum"),
            engagement=("engagement", "sum"),
        )
        .sort_values("date")
    )
    grouped["engagement_rate"] = grouped.apply(
        lambda row: _safe_percentage(float(row["engagement"]), float(row["views"])),
        axis=1,
    )
    grouped["date"] = grouped["date"].astype(str)
    return grouped.to_dict(orient="records")


def _media_rows_payload(df: pd.DataFrame) -> list[dict[str, object]]:
    if df.empty:
        return []
    rows = df.sort_values(["views", "engagement", "date"], ascending=[False, False, False]).copy()
    rows["date"] = rows["date"].astype(str)
    rows["created_at"] = rows["created_at"].dt.strftime("%Y-%m-%d %H:%M:%S").fillna("")
    return rows.to_dict(orient="records")
