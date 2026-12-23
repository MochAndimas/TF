"""DataFrame preparation for Instagram analytics."""

import pandas as pd


def _daily_dataframe(rows: list[dict[str, object]]) -> pd.DataFrame:
    if not rows:
        return pd.DataFrame()
    df = pd.DataFrame(rows)
    df["date"] = pd.to_datetime(df["date"]).dt.date
    if "engagement_rate" not in df.columns:
        df["engagement_rate"] = 0.0
    for column in ("reels_watch_time", "reels_avg_watch_time"):
        if column not in df.columns:
            df[column] = 0
    for column in [
        "total_followers",
        "new_followers",
        "unfollowers",
        "total_engagement",
        "likes",
        "comments",
        "shares",
        "saves",
    ]:
        df[column] = pd.to_numeric(df[column], errors="coerce").fillna(0).astype(int)
    df["engagement_rate"] = pd.to_numeric(df["engagement_rate"], errors="coerce").fillna(0.0).astype(float)
    return df.sort_values("date")

def _media_daily_dataframe(rows: list[dict[str, object]]) -> pd.DataFrame:
    if not rows:
        return pd.DataFrame()
    df = pd.DataFrame(rows)
    df["date"] = pd.to_datetime(df["date"]).dt.date
    if "media_bucket" not in df.columns:
        df["media_bucket"] = df.get("media_product_type", "").fillna("").astype(str)
    df["media_bucket"] = df["media_bucket"].fillna("").astype(str)
    if "engagement_rate" not in df.columns:
        df["engagement_rate"] = 0.0
    for column in [
        "media_count",
        "total_engagement",
        "likes",
        "comments",
        "shares",
        "saves",
        "reach",
        "views",
        "reels_watch_time",
        "profile_visits",
        "follows",
    ]:
        df[column] = pd.to_numeric(df[column], errors="coerce").fillna(0).astype(int)
    df["reels_avg_watch_time"] = pd.to_numeric(df["reels_avg_watch_time"], errors="coerce").fillna(0.0).astype(float)
    df["engagement_rate"] = pd.to_numeric(df["engagement_rate"], errors="coerce").fillna(0.0).astype(float)
    return df.sort_values(["date", "media_bucket"])

def _media_dataframe(rows: list[dict[str, object]]) -> pd.DataFrame:
    if not rows:
        return pd.DataFrame()
    df = pd.DataFrame(rows)
    df["date"] = pd.to_datetime(df["date"]).dt.date
    if "engagement_rate" not in df.columns:
        df["engagement_rate"] = 0.0
    for column in ("reels_watch_time", "reels_avg_watch_time"):
        if column not in df.columns:
            df[column] = 0
    for column in [
        "likes",
        "comments",
        "shares",
        "saves",
        "reach",
        "views",
        "reels_watch_time",
        "profile_visits",
        "follows",
        "total_engagement",
    ]:
        df[column] = pd.to_numeric(df[column], errors="coerce").fillna(0).astype(int)
    df["reels_avg_watch_time"] = pd.to_numeric(df["reels_avg_watch_time"], errors="coerce").fillna(0.0).astype(float)
    df["engagement_rate"] = pd.to_numeric(df["engagement_rate"], errors="coerce").fillna(0.0).astype(float)
    for column in ["media_id", "media_type", "media_product_type", "caption", "permalink"]:
        df[column] = df[column].fillna("").astype(str)
    return df.sort_values(["total_engagement", "reach", "date"], ascending=[False, False, False])

def _hashtag_dataframe(rows: list[dict[str, object]]) -> pd.DataFrame:
    if not rows:
        return pd.DataFrame()
    df = pd.DataFrame(rows)
    for column in [
        "post_count",
        "total_engagement",
        "likes",
        "comments",
        "shares",
        "saves",
        "reach",
        "views",
        "profile_visits",
        "follows",
    ]:
        df[column] = pd.to_numeric(df[column], errors="coerce").fillna(0).astype(int)
    for column in ["engagement_rate", "avg_engagement_per_post"]:
        df[column] = pd.to_numeric(df[column], errors="coerce").fillna(0.0).astype(float)
    df["hashtag"] = df["hashtag"].fillna("").astype(str)
    return df.sort_values(["total_engagement", "reach", "post_count"], ascending=[False, False, False])

def _best_time_dataframe(rows: list[dict[str, object]]) -> pd.DataFrame:
    if not rows:
        return pd.DataFrame()
    df = pd.DataFrame(rows)
    for column in [
        "day_order",
        "hour",
        "post_count",
        "total_engagement",
        "reach",
        "views",
        "likes",
        "comments",
        "shares",
        "saves",
    ]:
        df[column] = pd.to_numeric(df[column], errors="coerce").fillna(0).astype(int)
    for column in ["avg_engagement", "avg_reach", "avg_views", "engagement_rate"]:
        df[column] = pd.to_numeric(df[column], errors="coerce").fillna(0.0).astype(float)
    for column in ["day_of_week", "hour_label", "slot_label"]:
        df[column] = df[column].fillna("").astype(str)
    return df.sort_values(["day_order", "hour"])
