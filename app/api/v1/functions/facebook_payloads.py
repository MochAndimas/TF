"""Facebook analytics summaries and payload rows."""

from __future__ import annotations

import pandas as pd


DAILY_REACTION_COLUMNS = [
    "reaction_like",
    "reaction_love",
    "reaction_wow",
    "reaction_haha",
    "reaction_sorry",
    "reaction_anger",
]


def _safe_percentage(numerator: float, denominator: float) -> float:
    return round((numerator / denominator) * 100, 2) if denominator else 0.0


def _weighted_average(df: pd.DataFrame, *, value_column: str, weight_column: str) -> float:
    if df.empty or value_column not in df.columns or weight_column not in df.columns:
        return 0.0
    values = pd.to_numeric(df[value_column], errors="coerce").fillna(0.0)
    weights = pd.to_numeric(df[weight_column], errors="coerce").fillna(0.0)
    weight_sum = float(weights.sum())
    if weight_sum <= 0:
        non_zero_values = values[values > 0]
        return round(float(non_zero_values.mean()), 2) if not non_zero_values.empty else 0.0
    return round(float((values * weights).sum() / weight_sum), 2)


def _daily_summary(df: pd.DataFrame) -> dict[str, object]:
    metric_keys = [
        "page_fans",
        "page_fan_adds",
        "page_fan_removes",
        "net_followers",
        "organic_impressions",
        "post_engagements",
        "total_reactions",
        "engagement_rate",
        "video_views",
        "video_view_time",
        "page_views",
    ]
    if df.empty:
        current = {key: 0 for key in metric_keys}
        return {"current_period": {"metrics": current}, "growth_percentage": {key: 0.0 for key in metric_keys}}

    current = {
        "page_fans": int(df.loc[df["page_fans"] > 0, "page_fans"].iloc[-1]) if (df["page_fans"] > 0).any() else 0,
        "page_fan_adds": int(df["page_fan_adds"].sum()),
        "page_fan_removes": int(df["page_fan_removes"].sum()),
        "net_followers": int(df["net_followers"].sum()),
        "organic_impressions": int(df["organic_impressions"].sum()),
        "post_engagements": int(df["post_engagements"].sum()),
        "total_reactions": int(df["total_reactions"].sum()),
        "video_views": int(df["video_views"].sum()),
        "video_view_time": int(df["video_view_time"].sum()),
        "page_views": int(df["page_views"].sum()),
    }
    current["engagement_rate"] = _safe_percentage(
        float(current["post_engagements"]),
        float(current["page_fans"]),
    )
    return {"current_period": {"metrics": current}}


def _media_summary(df: pd.DataFrame) -> dict[str, object]:
    if df.empty:
        empty_summary = {
            "post_count": 0,
            "total_engagement": 0,
            "total_reactions": 0,
            "post_clicks": 0,
            "post_media_view": 0,
            "post_video_views": 0,
            "post_video_view_time": 0,
            "post_video_avg_time_watched": 0,
            "post_video_length": 0,
            "engagement_rate": 0.0,
            "avg_engagement_per_post": 0.0,
        }
        empty_summary["by_type"] = []
        return empty_summary
    post_count = int(df["post_id"].nunique())
    total_engagement = int(df["total_engagement"].sum())
    summary = {
        "post_count": post_count,
        "total_engagement": total_engagement,
        "total_reactions": int(df["total_reactions"].sum()),
        "post_clicks": int(df["post_clicks"].sum()),
        "post_media_view": int(df["post_media_view"].sum()),
        "post_video_views": int(df["post_video_views"].sum()),
        "post_video_view_time": int(df["post_video_view_time"].sum()),
        "post_video_avg_time_watched": _weighted_average(
            df,
            value_column="post_video_avg_time_watched",
            weight_column="post_video_views",
        ),
        "post_video_length": _weighted_average(
            df,
            value_column="post_video_length",
            weight_column="post_video_views",
        ),
        "engagement_rate": _safe_percentage(float(total_engagement), float(df["post_media_view"].sum())),
        "avg_engagement_per_post": round(total_engagement / post_count, 2) if post_count else 0.0,
    }
    grouped = (
        df.groupby("post_type", as_index=False)
        .agg(
            post_count=("post_id", "nunique"),
            total_engagement=("total_engagement", "sum"),
            total_reactions=("total_reactions", "sum"),
            comments=("comments", "sum"),
            shares=("shares", "sum"),
            post_clicks=("post_clicks", "sum"),
            post_media_view=("post_media_view", "sum"),
            post_video_views=("post_video_views", "sum"),
            post_video_view_time=("post_video_view_time", "sum"),
        )
        .sort_values(["total_engagement", "post_media_view"], ascending=[False, False])
    )
    grouped["engagement_rate"] = grouped.apply(
        lambda row: _safe_percentage(float(row["total_engagement"]), float(row["post_media_view"])),
        axis=1,
    )
    grouped["post_video_avg_time_watched"] = grouped.apply(
        lambda row: _weighted_average(
            df[df["post_type"] == row["post_type"]],
            value_column="post_video_avg_time_watched",
            weight_column="post_video_views",
        ),
        axis=1,
    )
    summary["by_type"] = grouped.to_dict(orient="records")
    return summary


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
        df.groupby(["date", "post_type"], as_index=False)
        .agg(
            post_count=("post_id", "nunique"),
            total_engagement=("total_engagement", "sum"),
            total_reactions=("total_reactions", "sum"),
            comments=("comments", "sum"),
            shares=("shares", "sum"),
            post_clicks=("post_clicks", "sum"),
            post_media_view=("post_media_view", "sum"),
            post_video_views=("post_video_views", "sum"),
            post_video_view_time=("post_video_view_time", "sum"),
        )
        .sort_values(["date", "post_type"])
    )
    grouped["engagement_rate"] = grouped.apply(
        lambda row: _safe_percentage(float(row["total_engagement"]), float(row["post_media_view"])),
        axis=1,
    )
    grouped["post_video_avg_time_watched"] = grouped.apply(
        lambda row: _weighted_average(
            df[(df["date"] == row["date"]) & (df["post_type"] == row["post_type"])],
            value_column="post_video_avg_time_watched",
            weight_column="post_video_views",
        ),
        axis=1,
    )
    grouped["date"] = grouped["date"].astype(str)
    return grouped.to_dict(orient="records")


def _media_rows_payload(df: pd.DataFrame) -> list[dict[str, object]]:
    if df.empty:
        return []
    rows = df.sort_values(["total_engagement", "post_media_view", "date"], ascending=[False, False, False]).copy()
    rows["engagement_rate"] = rows.apply(
        lambda row: _safe_percentage(float(row["total_engagement"]), float(row["post_media_view"])),
        axis=1,
    )
    rows["date"] = rows["date"].astype(str)
    rows["created_time"] = rows["created_time"].dt.strftime("%Y-%m-%d %H:%M:%S").fillna("")
    return rows.to_dict(orient="records")
