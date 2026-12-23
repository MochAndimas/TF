"""DataFrame preparation for Facebook analytics."""

import pandas as pd


def _daily_dataframe(rows: list[dict[str, object]]) -> pd.DataFrame:
    if not rows:
        return pd.DataFrame()
    df = pd.DataFrame(rows)
    df["date"] = pd.to_datetime(df["date"]).dt.date
    if "post_type" not in df.columns:
        df["post_type"] = "UNKNOWN"
    df["post_type"] = df["post_type"].fillna("UNKNOWN").astype(str).str.upper().replace("", "UNKNOWN")
    if "engagement_rate" not in df.columns:
        df["engagement_rate"] = 0.0
    if "video_view_time" not in df.columns:
        df["video_view_time"] = 0
    for column in [
        "page_fans",
        "page_fan_adds",
        "page_fan_removes",
        "net_followers",
        "organic_impressions",
        "post_engagements",
        "engagement_rate",
        "reaction_like",
        "reaction_love",
        "reaction_wow",
        "reaction_haha",
        "reaction_sorry",
        "reaction_anger",
        "total_reactions",
        "video_views",
        "video_view_time",
        "page_views",
    ]:
        if column == "engagement_rate":
            df[column] = pd.to_numeric(df[column], errors="coerce").fillna(0.0).astype(float)
        else:
            df[column] = pd.to_numeric(df[column], errors="coerce").fillna(0).astype(int)
    return df.sort_values(["date", "post_type"])

def _media_daily_dataframe(rows: list[dict[str, object]]) -> pd.DataFrame:
    if not rows:
        return pd.DataFrame()
    df = pd.DataFrame(rows)
    df["date"] = pd.to_datetime(df["date"]).dt.date
    if "post_type" not in df.columns:
        df["post_type"] = "UNKNOWN"
    df["post_type"] = df["post_type"].fillna("UNKNOWN").astype(str).str.upper().replace("", "UNKNOWN")
    if "engagement_rate" not in df.columns:
        df["engagement_rate"] = 0.0
    for column in ("post_video_view_time", "post_video_avg_time_watched"):
        if column not in df.columns:
            df[column] = 0
    for column in [
        "post_count",
        "total_engagement",
        "total_reactions",
        "comments",
        "shares",
        "post_clicks",
        "post_media_view",
        "post_video_views",
        "post_video_view_time",
        "engagement_rate",
    ]:
        if column == "engagement_rate":
            df[column] = pd.to_numeric(df[column], errors="coerce").fillna(0.0).astype(float)
        else:
            df[column] = pd.to_numeric(df[column], errors="coerce").fillna(0).astype(int)
    df["post_video_avg_time_watched"] = pd.to_numeric(df["post_video_avg_time_watched"], errors="coerce").fillna(0.0).astype(float)
    return df.sort_values("date")

def _media_dataframe(rows: list[dict[str, object]]) -> pd.DataFrame:
    if not rows:
        return pd.DataFrame()
    df = pd.DataFrame(rows)
    df["date"] = pd.to_datetime(df["date"]).dt.date
    if "engagement_rate" not in df.columns:
        df["engagement_rate"] = 0.0
    for column in ("post_video_view_time", "post_video_avg_time_watched", "post_video_length"):
        if column not in df.columns:
            df[column] = 0
    for column in [
        "total_engagement",
        "total_reactions",
        "comments",
        "shares",
        "post_clicks",
        "post_media_view",
        "post_video_views",
        "post_video_view_time",
        "post_video_length",
        "engagement_rate",
    ]:
        if column == "engagement_rate":
            df[column] = pd.to_numeric(df[column], errors="coerce").fillna(0.0).astype(float)
        else:
            df[column] = pd.to_numeric(df[column], errors="coerce").fillna(0).astype(int)
    df["post_video_avg_time_watched"] = pd.to_numeric(df["post_video_avg_time_watched"], errors="coerce").fillna(0.0).astype(float)
    for column in ["post_id", "post_type", "message", "permalink_url"]:
        df[column] = df[column].fillna("").astype(str)
    return df.sort_values(["total_engagement", "post_media_view", "date"], ascending=[False, False, False])
