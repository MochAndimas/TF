"""Instagram analytics summaries and payload rows."""

from __future__ import annotations

import pandas as pd

from app.api.v1.functions.instagram_content import _safe_percentage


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


def _latest_non_zero(series: pd.Series) -> int:
    non_zero = series[pd.to_numeric(series, errors="coerce").fillna(0) > 0]
    if non_zero.empty:
        return 0
    return int(non_zero.iloc[-1])


def _summary_payload(df: pd.DataFrame) -> dict[str, object]:
    if df.empty:
        current = {
            "total_followers": 0,
            "new_followers": 0,
            "unfollowers": 0,
            "total_engagement": 0,
            "likes": 0,
            "comments": 0,
            "shares": 0,
            "saves": 0,
            "engagement_rate": 0.0,
            "engagement_per_new_follower": 0.0,
        }
        return {"current_period": {"metrics": current}, "growth_percentage": {key: 0.0 for key in current}}

    current = {
        "total_followers": _latest_non_zero(df["total_followers"]),
        "new_followers": int(df["new_followers"].sum()),
        "unfollowers": int(df["unfollowers"].sum()),
        "total_engagement": int(df["total_engagement"].sum()),
        "likes": int(df["likes"].sum()),
        "comments": int(df["comments"].sum()),
        "shares": int(df["shares"].sum()),
        "saves": int(df["saves"].sum()),
    }
    current["engagement_per_new_follower"] = round(
        current["total_engagement"] / current["new_followers"],
        2,
    ) if current["new_followers"] else 0.0
    current["engagement_rate"] = _safe_percentage(
        float(current["total_engagement"]),
        float(current["total_followers"]),
    )

    return {"current_period": {"metrics": current}}


def _daily_rows_payload(df: pd.DataFrame) -> list[dict[str, object]]:
    if df.empty:
        return []
    rows = df.sort_values("date").copy()
    rows["engagement_rate"] = rows.apply(
        lambda row: _safe_percentage(float(row["total_engagement"]), float(row["total_followers"])),
        axis=1,
    )
    rows["date"] = rows["date"].astype(str)
    return rows.to_dict(orient="records")


def _media_summary_payload(df: pd.DataFrame) -> dict[str, object]:
    if df.empty:
        totals = {
            "media_count": 0,
            "feed_count": 0,
            "reels_count": 0,
            "total_engagement": 0,
            "reach": 0,
            "views": 0,
            "reels_watch_time": 0,
            "reels_avg_watch_time": 0,
            "profile_visits": 0,
            "follows": 0,
            "engagement_rate": 0.0,
            "avg_engagement_per_media": 0.0,
        }
        return {"totals": totals, "by_type": []}

    totals = {
        "media_count": int(len(df)),
        "feed_count": int((df["media_product_type"] == "FEED").sum()),
        "reels_count": int((df["media_product_type"] == "REELS").sum()),
        "total_engagement": int(df["total_engagement"].sum()),
        "reach": int(df["reach"].sum()),
        "views": int(df["views"].sum()),
        "reels_watch_time": int(df["reels_watch_time"].sum()),
        "profile_visits": int(df["profile_visits"].sum()),
        "follows": int(df["follows"].sum()),
    }
    totals["reels_avg_watch_time"] = _weighted_average(
        df.loc[df["media_product_type"] == "REELS"],
        value_column="reels_avg_watch_time",
        weight_column="views",
    )
    totals["avg_engagement_per_media"] = round(totals["total_engagement"] / totals["media_count"], 2) if totals["media_count"] else 0.0
    totals["engagement_rate"] = _safe_percentage(float(totals["total_engagement"]), float(totals["reach"]))

    bucketed = df.copy()
    bucketed["media_bucket"] = bucketed.apply(
        lambda row: "REELS"
        if str(row["media_product_type"]).upper() == "REELS"
        else str(row["media_type"]).upper(),
        axis=1,
    )
    grouped = (
        bucketed.groupby("media_bucket", as_index=False)
        .agg(
            media_count=("media_id", "nunique"),
            total_engagement=("total_engagement", "sum"),
            likes=("likes", "sum"),
            comments=("comments", "sum"),
            shares=("shares", "sum"),
            saves=("saves", "sum"),
            reach=("reach", "sum"),
            views=("views", "sum"),
            reels_watch_time=("reels_watch_time", "sum"),
            profile_visits=("profile_visits", "sum"),
            follows=("follows", "sum"),
        )
        .sort_values("media_bucket")
    )
    grouped["avg_engagement_per_media"] = grouped.apply(
        lambda row: round(float(row["total_engagement"]) / float(row["media_count"]), 2)
        if float(row["media_count"]) else 0.0,
        axis=1,
    )
    grouped["engagement_rate"] = grouped.apply(
        lambda row: _safe_percentage(float(row["total_engagement"]), float(row["reach"])),
        axis=1,
    )
    grouped["reels_avg_watch_time"] = grouped.apply(
        lambda row: _weighted_average(
            bucketed[bucketed["media_bucket"] == row["media_bucket"]],
            value_column="reels_avg_watch_time",
            weight_column="views",
        ),
        axis=1,
    )
    return {"totals": totals, "by_type": grouped.to_dict(orient="records")}


def _media_daily_rows_payload(df: pd.DataFrame) -> list[dict[str, object]]:
    if df.empty:
        return []
    bucketed = df.copy()
    bucketed["media_bucket"] = bucketed.apply(
        lambda row: "REELS"
        if str(row["media_product_type"]).upper() == "REELS"
        else str(row["media_type"]).upper(),
        axis=1,
    )
    grouped = (
        bucketed.groupby(["date", "media_bucket"], as_index=False)
        .agg(
            media_count=("media_id", "nunique"),
            total_engagement=("total_engagement", "sum"),
            likes=("likes", "sum"),
            comments=("comments", "sum"),
            shares=("shares", "sum"),
            saves=("saves", "sum"),
            reach=("reach", "sum"),
            views=("views", "sum"),
            reels_watch_time=("reels_watch_time", "sum"),
            profile_visits=("profile_visits", "sum"),
            follows=("follows", "sum"),
        )
        .sort_values(["date", "media_bucket"])
    )
    grouped["engagement_rate"] = grouped.apply(
        lambda row: _safe_percentage(float(row["total_engagement"]), float(row["reach"])),
        axis=1,
    )
    grouped["reels_avg_watch_time"] = grouped.apply(
        lambda row: _weighted_average(
            bucketed[
                (bucketed["date"] == row["date"])
                & (bucketed["media_bucket"] == row["media_bucket"])
            ],
            value_column="reels_avg_watch_time",
            weight_column="views",
        ),
        axis=1,
    )
    grouped["date"] = grouped["date"].astype(str)
    return grouped.to_dict(orient="records")


def _media_rows_payload(df: pd.DataFrame) -> list[dict[str, object]]:
    if df.empty:
        return []
    rows = df.sort_values(["total_engagement", "reach", "date"], ascending=[False, False, False]).copy()
    rows["engagement_rate"] = rows.apply(
        lambda row: _safe_percentage(float(row["total_engagement"]), float(row["reach"])),
        axis=1,
    )
    rows["date"] = rows["date"].astype(str)
    rows["timestamp"] = rows["timestamp"].dt.strftime("%Y-%m-%d %H:%M:%S").fillna("")
    return rows.to_dict(orient="records")
