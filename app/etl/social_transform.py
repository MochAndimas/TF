"""Normalize organic social account and media insight data."""

import pandas as pd


def parse_instagram_insights_dataframe(raw_rows: list[dict]) -> pd.DataFrame:
    """Parse Instagram insight rows into normalized daily metrics."""
    if not raw_rows:
        return pd.DataFrame()

    df = pd.DataFrame(raw_rows)
    required_columns = [
        "date",
        "total_followers",
        "new_followers",
        "unfollowers",
        "total_engagement",
        "likes",
        "comments",
        "shares",
        "saves",
    ]
    missing_columns = [column for column in required_columns if column not in df.columns]
    if missing_columns:
        raise ValueError(f"Missing columns in Instagram insights payload: {missing_columns}")

    df["date"] = pd.to_datetime(df["date"], errors="coerce").dt.date
    for column in required_columns:
        if column == "date":
            continue
        df[column] = pd.to_numeric(df[column], errors="coerce").fillna(0).astype(int)
    df = df[df["date"].notna()]
    return df.sort_values("date")


def parse_tiktok_insights_dataframe(raw_rows: list[dict]) -> pd.DataFrame:
    """Parse TikTok account snapshot rows into normalized daily metrics."""
    if not raw_rows:
        return pd.DataFrame()

    df = pd.DataFrame(raw_rows)
    required_columns = [
        "date",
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
    missing_columns = [column for column in required_columns if column not in df.columns]
    if missing_columns:
        raise ValueError(f"Missing columns in TikTok insights payload: {missing_columns}")

    df["date"] = pd.to_datetime(df["date"], errors="coerce").dt.date
    integer_columns = [
        "followers_snapshot",
        "total_likes",
        "video_count",
        "views",
        "likes",
        "comments",
        "shares",
        "engagement",
    ]
    for column in integer_columns:
        df[column] = pd.to_numeric(df[column], errors="coerce").fillna(0).astype(int)
    df["engagement_rate"] = pd.to_numeric(df["engagement_rate"], errors="coerce").fillna(0).astype(float)
    df = df[df["date"].notna()]
    return df.sort_values("date")


def parse_tiktok_media_insights_dataframe(raw_rows: list[dict]) -> pd.DataFrame:
    """Parse TikTok video rows into normalized media-grain metrics."""
    if not raw_rows:
        return pd.DataFrame()

    df = pd.DataFrame(raw_rows)
    required_columns = [
        "date",
        "video_id",
        "created_at",
        "description",
        "permalink",
        "cover_image_url",
        "duration",
        "views",
        "likes",
        "comments",
        "shares",
        "engagement",
        "engagement_rate",
    ]
    missing_columns = [column for column in required_columns if column not in df.columns]
    if missing_columns:
        raise ValueError(f"Missing columns in TikTok media insights payload: {missing_columns}")

    df["date"] = pd.to_datetime(df["date"], errors="coerce").dt.date
    df["created_at"] = pd.to_datetime(df["created_at"], errors="coerce", utc=True)
    for column in ("video_id", "description", "permalink", "cover_image_url"):
        df[column] = df[column].fillna("").astype(str).str.strip()
    for column in ("duration", "views", "likes", "comments", "shares", "engagement"):
        df[column] = pd.to_numeric(df[column], errors="coerce").fillna(0).astype(int)
    df["engagement_rate"] = pd.to_numeric(df["engagement_rate"], errors="coerce").fillna(0.0).astype(float)
    df = df[df["date"].notna() & df["created_at"].notna() & df["video_id"].ne("")]
    df = df.sort_values(["date", "created_at", "video_id"]).drop_duplicates(
        subset=["video_id"],
        keep="last",
    )
    return df.sort_values(["date", "video_id"])


def parse_youtube_daily_insight_dataframe(raw_rows: list[dict]) -> pd.DataFrame:
    """Parse YouTube Analytics rows into normalized daily metrics."""
    if not raw_rows:
        return pd.DataFrame()

    df = pd.DataFrame(raw_rows)
    required_columns = [
        "date",
        "views",
        "watch_hours",
        "subscribers_gained",
        "subscribers_lost",
        "net_subscribers",
        "likes",
        "comments",
        "shares",
        "average_view_duration",
    ]
    missing_columns = [column for column in required_columns if column not in df.columns]
    if missing_columns:
        raise ValueError(f"Missing columns in YouTube daily insight payload: {missing_columns}")

    df["date"] = pd.to_datetime(df["date"], errors="coerce").dt.date
    integer_columns = [
        "views",
        "subscribers_gained",
        "subscribers_lost",
        "net_subscribers",
        "likes",
        "comments",
        "shares",
    ]
    for column in integer_columns:
        df[column] = pd.to_numeric(df[column], errors="coerce").fillna(0).astype(int)
    for column in ("watch_hours", "average_view_duration"):
        df[column] = pd.to_numeric(df[column], errors="coerce").fillna(0.0).astype(float)
    df = df[df["date"].notna()]
    return df.sort_values("date")


def parse_youtube_media_insight_dataframe(raw_rows: list[dict]) -> pd.DataFrame:
    """Parse YouTube per-content snapshot rows into a normalized dataframe."""
    if not raw_rows:
        return pd.DataFrame()

    df = pd.DataFrame(raw_rows)
    required_columns = [
        "date",
        "video_id",
        "title",
        "published_at",
        "content_type",
        "thumbnail_url",
        "permalink",
        "views",
        "watch_hours",
        "average_view_percentage",
        "likes",
        "comments",
        "shares",
        "subscribers_gained",
    ]
    missing_columns = [column for column in required_columns if column not in df.columns]
    if missing_columns:
        raise ValueError(f"Missing columns in YouTube media insight payload: {missing_columns}")

    df["date"] = pd.to_datetime(df["date"], errors="coerce").dt.date
    df["published_at"] = pd.to_datetime(df["published_at"], errors="coerce", utc=True)
    for column in ("video_id", "title", "content_type", "permalink"):
        df[column] = df[column].fillna("").astype(str).str.strip()
    df["content_type"] = df["content_type"].str.upper().replace("", "UNKNOWN")

    for column in ("views", "likes", "comments", "shares", "subscribers_gained"):
        df[column] = pd.to_numeric(df[column], errors="coerce").fillna(0).astype(int)
    for column in ("watch_hours", "average_view_percentage"):
        df[column] = pd.to_numeric(df[column], errors="coerce").fillna(0.0).astype(float)
    df = df[df["date"].notna() & df["published_at"].notna() & df["video_id"].ne("")]
    df = df.sort_values(["date", "published_at", "video_id"]).drop_duplicates(
        subset=["video_id"],
        keep="last",
    )
    return df.sort_values(["date", "video_id"])


def parse_instagram_media_insights_dataframe(raw_rows: list[dict]) -> pd.DataFrame:
    """Parse Instagram media insight rows into normalized media-grain metrics."""
    if not raw_rows:
        return pd.DataFrame()

    df = pd.DataFrame(raw_rows)
    required_columns = [
        "date",
        "media_id",
        "media_type",
        "media_product_type",
        "timestamp",
        "caption",
        "permalink",
        "media_url",
        "thumbnail_url",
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
        "total_engagement",
    ]
    missing_columns = [column for column in required_columns if column not in df.columns]
    if missing_columns:
        raise ValueError(f"Missing columns in Instagram media insights payload: {missing_columns}")

    parsed_timestamp = pd.to_datetime(df["timestamp"], errors="coerce")
    if getattr(parsed_timestamp.dt, "tz", None) is not None:
        parsed_timestamp = parsed_timestamp.dt.tz_localize(None)

    parsed = pd.DataFrame(
        {
            "date": pd.to_datetime(df["date"], errors="coerce").dt.date,
            "media_id": df["media_id"].fillna("").astype(str).str.strip(),
            "media_type": df["media_type"].fillna("").astype(str).str.strip().str.upper(),
            "media_product_type": df["media_product_type"].fillna("").astype(str).str.strip().str.upper(),
            "timestamp": parsed_timestamp,
            "caption": df["caption"].where(df["caption"].notna(), None),
            "permalink": df["permalink"].where(df["permalink"].notna(), None),
            "media_url": df["media_url"].where(df["media_url"].notna(), None),
            "thumbnail_url": df["thumbnail_url"].where(df["thumbnail_url"].notna(), None),
        }
    )
    metric_columns = [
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
        "total_engagement",
    ]
    for column in metric_columns:
        parsed[column] = pd.to_numeric(df[column], errors="coerce").fillna(0).astype(int)
    parsed = parsed[
        parsed["date"].notna()
        & (parsed["media_id"] != "")
        & parsed["media_product_type"].isin(["FEED", "REELS"])
    ].copy()
    if parsed.empty:
        return parsed
    parsed = parsed.drop_duplicates(subset=["media_id"], keep="last")
    return parsed.sort_values(["date", "media_product_type", "media_id"])


def parse_facebook_page_insights_dataframe(raw_rows: list[dict]) -> pd.DataFrame:
    """Parse Facebook Page daily insight rows into normalized metrics."""
    if not raw_rows:
        return pd.DataFrame()

    df = pd.DataFrame(raw_rows)
    required_columns = [
        "page_id",
        "date",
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
    missing_columns = [column for column in required_columns if column not in df.columns]
    if missing_columns:
        raise ValueError(f"Missing columns in Facebook Page insights payload: {missing_columns}")

    df["page_id"] = df["page_id"].fillna("").astype(str).str.strip()
    df["date"] = pd.to_datetime(df["date"], errors="coerce").dt.date
    for column in required_columns:
        if column in {"page_id", "date"}:
            continue
        df[column] = pd.to_numeric(df[column], errors="coerce").fillna(0).astype(int)
    df = df[(df["date"].notna()) & (df["page_id"] != "")].copy()
    return df.sort_values(["date", "page_id"])


def parse_facebook_page_media_insights_dataframe(raw_rows: list[dict]) -> pd.DataFrame:
    """Parse Facebook Page post/media insight rows into normalized media-grain metrics."""
    if not raw_rows:
        return pd.DataFrame()

    df = pd.DataFrame(raw_rows)
    required_columns = [
        "page_id",
        "date",
        "post_id",
        "post_type",
        "status_type",
        "created_time",
        "message",
        "permalink_url",
        "full_picture",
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
    missing_columns = [column for column in required_columns if column not in df.columns]
    if missing_columns:
        raise ValueError(f"Missing columns in Facebook Page media insights payload: {missing_columns}")

    parsed_created_time = pd.to_datetime(df["created_time"], errors="coerce")
    if getattr(parsed_created_time.dt, "tz", None) is not None:
        parsed_created_time = parsed_created_time.dt.tz_localize(None)

    parsed = pd.DataFrame(
        {
            "page_id": df["page_id"].fillna("").astype(str).str.strip(),
            "date": pd.to_datetime(df["date"], errors="coerce").dt.date,
            "post_id": df["post_id"].fillna("").astype(str).str.strip(),
            "post_type": df["post_type"].fillna("").astype(str).str.strip().str.upper(),
            "status_type": df["status_type"].where(df["status_type"].notna(), None),
            "created_time": parsed_created_time,
            "message": df["message"].where(df["message"].notna(), None),
            "permalink_url": df["permalink_url"].where(df["permalink_url"].notna(), None),
            "full_picture": df["full_picture"].where(df["full_picture"].notna(), None),
        }
    )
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
    for column in metric_columns:
        parsed[column] = pd.to_numeric(df[column], errors="coerce").fillna(0).astype(int)
    parsed = parsed[
        parsed["date"].notna()
        & (parsed["page_id"] != "")
        & (parsed["post_id"] != "")
    ].copy()
    if parsed.empty:
        return parsed
    parsed = parsed.drop_duplicates(subset=["post_id"], keep="last")
    return parsed.sort_values(["date", "page_id", "post_id"])


