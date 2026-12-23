"""DataFrame preparation for YouTube analytics."""

import pandas as pd


def _daily_dataframe(rows: list[dict[str, object]]) -> pd.DataFrame:
    if not rows:
        return pd.DataFrame()
    df = pd.DataFrame(rows)
    df["date"] = pd.to_datetime(df["date"]).dt.date
    for column in [
        "views",
        "subscribers_gained",
        "subscribers_lost",
        "net_subscribers",
        "likes",
        "comments",
        "shares",
        "total_engagement",
    ]:
        df[column] = pd.to_numeric(df[column], errors="coerce").fillna(0).astype(int)
    for column in ["watch_hours", "average_view_duration"]:
        df[column] = pd.to_numeric(df[column], errors="coerce").fillna(0.0)
    return df.sort_values("date")


def _media_daily_dataframe(rows: list[dict[str, object]]) -> pd.DataFrame:
    if not rows:
        return pd.DataFrame()
    df = pd.DataFrame(rows)
    df["date"] = pd.to_datetime(df["date"]).dt.date
    df["content_type"] = df["content_type"].fillna("").astype(str)
    for column in [
        "video_count",
        "views",
        "likes",
        "comments",
        "shares",
        "subscribers_gained",
        "total_engagement",
    ]:
        df[column] = pd.to_numeric(df[column], errors="coerce").fillna(0).astype(int)
    df["watch_hours"] = pd.to_numeric(df["watch_hours"], errors="coerce").fillna(0.0)
    return df.sort_values(["date", "content_type"])


def _media_dataframe(rows: list[dict[str, object]]) -> pd.DataFrame:
    if not rows:
        return pd.DataFrame()
    df = pd.DataFrame(rows)
    df["date"] = pd.to_datetime(df["date"]).dt.date
    df["published_at"] = pd.to_datetime(df["published_at"], errors="coerce")
    for column in ["views", "likes", "comments", "shares", "subscribers_gained", "total_engagement"]:
        df[column] = pd.to_numeric(df[column], errors="coerce").fillna(0).astype(int)
    for column in ["watch_hours", "average_view_percentage"]:
        df[column] = pd.to_numeric(df[column], errors="coerce").fillna(0.0)
    for column in ["video_id", "title", "content_type", "thumbnail_url", "permalink"]:
        df[column] = df[column].fillna("").astype(str)
    return df.sort_values(["views", "total_engagement", "date"], ascending=[False, False, False])
