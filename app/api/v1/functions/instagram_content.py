"""Instagram hashtag and posting-time analytics payloads."""

import re

import pandas as pd


HASHTAG_PATTERN = re.compile(r"(?<![\w])#([\w]+)", re.UNICODE)


def _safe_percentage(numerator: float, denominator: float) -> float:
    return round((numerator / denominator) * 100, 2) if denominator else 0.0

def _extract_hashtags(caption: object) -> list[str]:
    tags = {
        f"#{match.group(1).lower()}"
        for match in HASHTAG_PATTERN.finditer(str(caption or ""))
    }
    return sorted(tags)

def _hashtag_rows_payload(df: pd.DataFrame) -> list[dict[str, object]]:
    if df.empty:
        return []

    rows: list[dict[str, object]] = []
    for _, media in df.iterrows():
        for hashtag in _extract_hashtags(media.get("caption")):
            rows.append(
                {
                    "hashtag": hashtag,
                    "media_id": media.get("media_id"),
                    "total_engagement": int(media.get("total_engagement") or 0),
                    "likes": int(media.get("likes") or 0),
                    "comments": int(media.get("comments") or 0),
                    "shares": int(media.get("shares") or 0),
                    "saves": int(media.get("saves") or 0),
                    "reach": int(media.get("reach") or 0),
                    "views": int(media.get("views") or 0),
                    "profile_visits": int(media.get("profile_visits") or 0),
                    "follows": int(media.get("follows") or 0),
                }
            )
    if not rows:
        return []

    hashtag_df = pd.DataFrame(rows)
    grouped = (
        hashtag_df.groupby("hashtag", as_index=False)
        .agg(
            post_count=("media_id", "nunique"),
            total_engagement=("total_engagement", "sum"),
            likes=("likes", "sum"),
            comments=("comments", "sum"),
            shares=("shares", "sum"),
            saves=("saves", "sum"),
            reach=("reach", "sum"),
            views=("views", "sum"),
            profile_visits=("profile_visits", "sum"),
            follows=("follows", "sum"),
        )
        .sort_values(["total_engagement", "reach", "post_count"], ascending=[False, False, False])
    )
    grouped["avg_engagement_per_post"] = grouped.apply(
        lambda row: round(float(row["total_engagement"]) / float(row["post_count"]), 2)
        if float(row["post_count"]) else 0.0,
        axis=1,
    )
    grouped["engagement_rate"] = grouped.apply(
        lambda row: _safe_percentage(float(row["total_engagement"]), float(row["reach"])),
        axis=1,
    )
    return grouped.to_dict(orient="records")

def _best_time_empty_payload() -> dict[str, object]:
    return {
        "summary": {
            "best_day": "",
            "best_hour": "",
            "best_slot": "",
            "best_slot_post_count": 0,
            "best_slot_engagement_rate": 0.0,
            "best_slot_avg_engagement": 0.0,
            "min_posts": 2,
        },
        "rows": [],
    }

def _best_time_rows_payload(df: pd.DataFrame) -> dict[str, object]:
    if df.empty or "timestamp" not in df.columns:
        return _best_time_empty_payload()

    rows = df.copy()
    rows["timestamp"] = pd.to_datetime(rows["timestamp"], errors="coerce")
    rows = rows.dropna(subset=["timestamp"])
    if rows.empty:
        return _best_time_empty_payload()

    rows["day_order"] = rows["timestamp"].dt.dayofweek
    rows["day_of_week"] = rows["timestamp"].dt.day_name()
    rows["hour"] = rows["timestamp"].dt.hour
    grouped = (
        rows.groupby(["day_order", "day_of_week", "hour"], as_index=False)
        .agg(
            post_count=("media_id", "nunique"),
            total_engagement=("total_engagement", "sum"),
            reach=("reach", "sum"),
            views=("views", "sum"),
            likes=("likes", "sum"),
            comments=("comments", "sum"),
            shares=("shares", "sum"),
            saves=("saves", "sum"),
        )
        .sort_values(["day_order", "hour"])
    )
    grouped["avg_engagement"] = grouped.apply(
        lambda row: round(float(row["total_engagement"]) / float(row["post_count"]), 2)
        if float(row["post_count"]) else 0.0,
        axis=1,
    )
    grouped["avg_reach"] = grouped.apply(
        lambda row: round(float(row["reach"]) / float(row["post_count"]), 2)
        if float(row["post_count"]) else 0.0,
        axis=1,
    )
    grouped["avg_views"] = grouped.apply(
        lambda row: round(float(row["views"]) / float(row["post_count"]), 2)
        if float(row["post_count"]) else 0.0,
        axis=1,
    )
    grouped["engagement_rate"] = grouped.apply(
        lambda row: _safe_percentage(float(row["total_engagement"]), float(row["reach"])),
        axis=1,
    )
    grouped["hour_label"] = grouped["hour"].map(lambda value: f"{int(value):02d}:00")
    grouped["slot_label"] = grouped["day_of_week"] + " " + grouped["hour_label"]

    min_posts = 2
    ranked = grouped[grouped["post_count"] >= min_posts].copy()
    if ranked.empty:
        ranked = grouped.copy()
    ranked = ranked.sort_values(
        ["engagement_rate", "avg_engagement", "post_count", "reach"],
        ascending=[False, False, False, False],
    )
    best_slot = ranked.iloc[0] if not ranked.empty else None

    best_day_grouped = (
        rows.groupby(["day_order", "day_of_week"], as_index=False)
        .agg(
            post_count=("media_id", "nunique"),
            total_engagement=("total_engagement", "sum"),
            reach=("reach", "sum"),
        )
    )
    best_day_grouped["engagement_rate"] = best_day_grouped.apply(
        lambda row: _safe_percentage(float(row["total_engagement"]), float(row["reach"])),
        axis=1,
    )
    best_day = best_day_grouped.sort_values(
        ["engagement_rate", "total_engagement", "post_count"],
        ascending=[False, False, False],
    ).iloc[0]

    best_hour_grouped = (
        rows.groupby("hour", as_index=False)
        .agg(
            post_count=("media_id", "nunique"),
            total_engagement=("total_engagement", "sum"),
            reach=("reach", "sum"),
        )
    )
    best_hour_grouped["engagement_rate"] = best_hour_grouped.apply(
        lambda row: _safe_percentage(float(row["total_engagement"]), float(row["reach"])),
        axis=1,
    )
    best_hour = best_hour_grouped.sort_values(
        ["engagement_rate", "total_engagement", "post_count"],
        ascending=[False, False, False],
    ).iloc[0]

    summary = {
        "best_day": str(best_day["day_of_week"]),
        "best_hour": f"{int(best_hour['hour']):02d}:00",
        "best_slot": str(best_slot["slot_label"]) if best_slot is not None else "",
        "best_slot_post_count": int(best_slot["post_count"]) if best_slot is not None else 0,
        "best_slot_engagement_rate": float(best_slot["engagement_rate"]) if best_slot is not None else 0.0,
        "best_slot_avg_engagement": float(best_slot["avg_engagement"]) if best_slot is not None else 0.0,
        "min_posts": min_posts,
    }
    return {"summary": summary, "rows": grouped.to_dict(orient="records")}
