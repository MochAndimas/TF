"""Build insert rows for social analytics data."""

from datetime import date

import pandas as pd

from app.etl.load_common import _normalize_sql_value


def build_instagram_insights_rows(df: pd.DataFrame, pull_date: date) -> list[dict]:
    """Convert normalized Instagram insights rows into insert dictionaries."""
    rows = []
    for _, row in df.iterrows():
        rows.append(
            {
                "date": row["date"],
                "total_followers": int(row["total_followers"]),
                "new_followers": int(row["new_followers"]),
                "unfollowers": int(row["unfollowers"]),
                "total_engagement": int(row["total_engagement"]),
                "likes": int(row["likes"]),
                "comments": int(row["comments"]),
                "shares": int(row["shares"]),
                "saves": int(row["saves"]),
                "pull_date": pull_date,
            }
        )
    return rows


def build_tiktok_insights_rows(df: pd.DataFrame, pull_date: date) -> list[dict]:
    """Convert normalized TikTok insight rows into insert dictionaries."""
    rows = []
    for _, row in df.iterrows():
        rows.append(
            {
                "date": row["date"],
                "followers_snapshot": int(row["followers_snapshot"]),
                "total_likes": int(row["total_likes"]),
                "video_count": int(row["video_count"]),
                "views": int(row["views"]),
                "likes": int(row["likes"]),
                "comments": int(row["comments"]),
                "shares": int(row["shares"]),
                "engagement": int(row["engagement"]),
                "engagement_rate": float(row["engagement_rate"]),
                "pull_date": pull_date,
            }
        )
    return rows


def build_tiktok_media_insights_rows(df: pd.DataFrame, pull_date: date) -> list[dict]:
    """Convert normalized TikTok media insight rows into insert dictionaries."""
    rows = []
    for _, row in df.iterrows():
        created_at = row["created_at"]
        if hasattr(created_at, "to_pydatetime"):
            created_at = created_at.to_pydatetime()
        if created_at.tzinfo is not None:
            created_at = created_at.replace(tzinfo=None)
        payload = {
            "date": row["date"],
            "video_id": row["video_id"],
            "created_at": created_at,
            "description": row.get("description") or None,
            "permalink": row.get("permalink") or None,
            "cover_image_url": row.get("cover_image_url") or None,
            "duration": int(row["duration"]),
            "views": int(row["views"]),
            "likes": int(row["likes"]),
            "comments": int(row["comments"]),
            "shares": int(row["shares"]),
            "engagement": int(row["engagement"]),
            "engagement_rate": float(row["engagement_rate"]),
            "pull_date": pull_date,
        }
        rows.append({key: _normalize_sql_value(value) for key, value in payload.items()})
    return rows


def build_youtube_daily_insight_rows(df: pd.DataFrame, pull_date: date) -> list[dict]:
    """Convert normalized YouTube daily metrics into insert dictionaries."""
    rows = []
    for _, row in df.iterrows():
        rows.append(
            {
                "date": row["date"],
                "views": int(row["views"]),
                "watch_hours": float(row["watch_hours"]),
                "subscribers_gained": int(row["subscribers_gained"]),
                "subscribers_lost": int(row["subscribers_lost"]),
                "net_subscribers": int(row["net_subscribers"]),
                "likes": int(row["likes"]),
                "comments": int(row["comments"]),
                "shares": int(row["shares"]),
                "average_view_duration": float(row["average_view_duration"]),
                "pull_date": pull_date,
            }
        )
    return rows


def build_youtube_media_insight_rows(df: pd.DataFrame, pull_date: date) -> list[dict]:
    """Convert normalized YouTube media snapshots into insert dictionaries."""
    rows = []
    for _, row in df.iterrows():
        published_at = row["published_at"]
        if hasattr(published_at, "to_pydatetime"):
            published_at = published_at.to_pydatetime()
        if published_at.tzinfo is not None:
            published_at = published_at.replace(tzinfo=None)
        rows.append(
            {
                "date": row["date"],
                "video_id": row["video_id"],
                "title": row["title"],
                "published_at": published_at,
                "content_type": row["content_type"],
                "thumbnail_url": None if pd.isna(row["thumbnail_url"]) else row["thumbnail_url"],
                "permalink": row["permalink"],
                "views": int(row["views"]),
                "watch_hours": float(row["watch_hours"]),
                "average_view_percentage": float(row["average_view_percentage"]),
                "likes": int(row["likes"]),
                "comments": int(row["comments"]),
                "shares": int(row["shares"]),
                "subscribers_gained": int(row["subscribers_gained"]),
                "pull_date": pull_date,
            }
        )
    return rows


def build_instagram_media_insights_rows(df: pd.DataFrame, pull_date: date) -> list[dict]:
    """Convert normalized Instagram media insights rows into insert dictionaries."""
    rows = []
    for _, row in df.iterrows():
        payload = {
            "date": row["date"],
            "media_id": row["media_id"],
            "media_type": row["media_type"],
            "media_product_type": row["media_product_type"],
            "timestamp": row.get("timestamp"),
            "caption": row.get("caption") or None,
            "permalink": row.get("permalink") or None,
            "media_url": row.get("media_url") or None,
            "thumbnail_url": row.get("thumbnail_url") or None,
            "likes": int(row["likes"]),
            "comments": int(row["comments"]),
            "shares": int(row["shares"]),
            "saves": int(row["saves"]),
            "reach": int(row["reach"]),
            "views": int(row["views"]),
            "reels_watch_time": int(row["reels_watch_time"]),
            "reels_avg_watch_time": int(row["reels_avg_watch_time"]),
            "profile_visits": int(row["profile_visits"]),
            "follows": int(row["follows"]),
            "total_engagement": int(row["total_engagement"]),
            "pull_date": pull_date,
        }
        rows.append({key: _normalize_sql_value(value) for key, value in payload.items()})
    return rows


def build_facebook_page_insights_rows(df: pd.DataFrame, pull_date: date) -> list[dict]:
    """Convert normalized Facebook Page insights rows into insert dictionaries."""
    metric_columns = [
        "page_fans",
        "page_fan_adds",
        "page_fan_removes",
        "page_impressions",
        "page_impressions_unique",
        "page_impressions_paid",
        "page_impressions_organic_v2",
        "page_post_engagements",
        "reaction_like",
        "reaction_love",
        "reaction_wow",
        "reaction_haha",
        "reaction_sorry",
        "reaction_anger",
        "page_video_views",
        "page_video_view_time",
        "page_views_total",
    ]
    rows = []
    for _, row in df.iterrows():
        payload = {
            "page_id": row["page_id"],
            "date": row["date"],
            "pull_date": pull_date,
        }
        for column in metric_columns:
            payload[column] = int(row[column])
        rows.append(payload)
    return rows


def build_facebook_page_media_insights_rows(df: pd.DataFrame, pull_date: date) -> list[dict]:
    """Convert normalized Facebook Page post/media insight rows into insert dictionaries."""
    metric_columns = [
        "likes",
        "comments",
        "shares",
        "reaction_like",
        "reaction_love",
        "reaction_wow",
        "reaction_haha",
        "reaction_sorry",
        "reaction_anger",
        "post_media_view",
        "post_clicks",
        "post_video_views",
        "post_video_view_time",
        "post_video_avg_time_watched",
        "post_video_length",
        "total_engagement",
    ]
    rows = []
    for _, row in df.iterrows():
        payload = {
            "page_id": row["page_id"],
            "date": row["date"],
            "post_id": row["post_id"],
            "post_type": row["post_type"],
            "status_type": row.get("status_type") or None,
            "created_time": row.get("created_time"),
            "message": row.get("message") or None,
            "permalink_url": row.get("permalink_url") or None,
            "full_picture": row.get("full_picture") or None,
            "pull_date": pull_date,
        }
        for column in metric_columns:
            payload[column] = int(row[column])
        rows.append({key: _normalize_sql_value(value) for key, value in payload.items()})
    return rows


