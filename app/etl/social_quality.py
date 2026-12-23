"""Data-quality validation for social account and media insights."""

import pandas as pd

from app.etl.quality_common import MIN_HISTORICAL_DATE, _duplicate_ratio


def validate_instagram_insights_dataframe(df: pd.DataFrame) -> None:
    """Validate transformed Instagram insights data before load."""
    if df.empty:
        return

    missing_key = df[["date"]].isna().any(axis=1).sum()
    if missing_key:
        raise ValueError(
            f"DQ failed: Instagram insights data has {int(missing_key)} rows with missing date."
        )

    invalid_dates = ((df["date"].isna()) | (df["date"] < MIN_HISTORICAL_DATE)).sum()
    if invalid_dates:
        raise ValueError(
            f"DQ failed: Instagram insights data has {int(invalid_dates)} rows with invalid dates."
        )

    metric_columns = [
        "total_followers",
        "new_followers",
        "unfollowers",
        "total_engagement",
        "likes",
        "comments",
        "shares",
        "saves",
    ]
    negative_metric = (
        df[metric_columns]
        .apply(lambda column: pd.to_numeric(column, errors="coerce").fillna(0) < 0)
        .any(axis=1)
        .sum()
    )
    if negative_metric:
        raise ValueError(
            f"DQ failed: Instagram insights data has {int(negative_metric)} rows with negative metrics."
        )

    dup_ratio = _duplicate_ratio(df, ["date"])
    if dup_ratio > 0:
        raise ValueError(f"DQ failed: Instagram insights duplicate key ratio {dup_ratio:.2%}.")


def validate_tiktok_insights_dataframe(df: pd.DataFrame) -> None:
    """Validate transformed TikTok account snapshot data before load."""
    if df.empty:
        return

    missing_key = df[["date"]].isna().any(axis=1).sum()
    if missing_key:
        raise ValueError(
            f"DQ failed: TikTok insights data has {int(missing_key)} rows with missing date."
        )

    invalid_dates = ((df["date"].isna()) | (df["date"] < MIN_HISTORICAL_DATE)).sum()
    if invalid_dates:
        raise ValueError(
            f"DQ failed: TikTok insights data has {int(invalid_dates)} rows with invalid dates."
        )

    metric_columns = [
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
    negative_metric = (
        df[metric_columns]
        .apply(lambda column: pd.to_numeric(column, errors="coerce").fillna(0) < 0)
        .any(axis=1)
        .sum()
    )
    if negative_metric:
        raise ValueError(
            f"DQ failed: TikTok insights data has {int(negative_metric)} rows with negative metrics."
        )

    dup_ratio = _duplicate_ratio(df, ["date"])
    if dup_ratio > 0:
        raise ValueError(f"DQ failed: TikTok insights duplicate key ratio {dup_ratio:.2%}.")


def validate_tiktok_media_insights_dataframe(df: pd.DataFrame) -> None:
    """Validate transformed TikTok media insight data before load."""
    if df.empty:
        return

    missing_key = df[["date", "video_id", "created_at"]].isna().any(axis=1).sum()
    if missing_key:
        raise ValueError(
            f"DQ failed: TikTok media insights data has {int(missing_key)} rows with missing keys."
        )

    invalid_dates = ((df["date"].isna()) | (df["date"] < MIN_HISTORICAL_DATE)).sum()
    if invalid_dates:
        raise ValueError(
            f"DQ failed: TikTok media insights data has {int(invalid_dates)} rows with invalid dates."
        )

    metric_columns = [
        "duration",
        "views",
        "likes",
        "comments",
        "shares",
        "engagement",
        "engagement_rate",
    ]
    negative_metric = (
        df[metric_columns]
        .apply(lambda column: pd.to_numeric(column, errors="coerce").fillna(0) < 0)
        .any(axis=1)
        .sum()
    )
    if negative_metric:
        raise ValueError(
            f"DQ failed: TikTok media insights data has {int(negative_metric)} rows with negative metrics."
        )

    invalid_engagement = (df["engagement"] != (df["likes"] + df["comments"] + df["shares"])).sum()
    if invalid_engagement:
        raise ValueError(
            f"DQ failed: TikTok media insights data has {int(invalid_engagement)} inconsistent engagement rows."
        )

    dup_ratio = _duplicate_ratio(df, ["video_id"])
    if dup_ratio > 0:
        raise ValueError(f"DQ failed: TikTok media insights duplicate video_id ratio {dup_ratio:.2%}.")


def validate_youtube_daily_insight_dataframe(df: pd.DataFrame) -> None:
    """Validate transformed YouTube channel metrics before load."""
    if df.empty:
        return

    missing_key = df[["date"]].isna().any(axis=1).sum()
    if missing_key:
        raise ValueError(
            f"DQ failed: YouTube daily insight data has {int(missing_key)} rows with missing date."
        )

    invalid_dates = ((df["date"].isna()) | (df["date"] < MIN_HISTORICAL_DATE)).sum()
    if invalid_dates:
        raise ValueError(
            f"DQ failed: YouTube daily insight data has {int(invalid_dates)} rows with invalid dates."
        )

    # YouTube can return negative daily likes after removals/corrections.
    # Preserve this signed API value; other activity counts stay nonnegative.
    nonnegative_columns = [
        "views",
        "watch_hours",
        "subscribers_gained",
        "subscribers_lost",
        "comments",
        "shares",
        "average_view_duration",
    ]
    negative_metric = (
        df[nonnegative_columns]
        .apply(lambda column: pd.to_numeric(column, errors="coerce").fillna(0) < 0)
        .any(axis=1)
        .sum()
    )
    if negative_metric:
        raise ValueError(
            f"DQ failed: YouTube daily insight data has {int(negative_metric)} rows with negative metrics."
        )

    invalid_net = (
        df["net_subscribers"]
        != (df["subscribers_gained"] - df["subscribers_lost"])
    ).sum()
    if invalid_net:
        raise ValueError(
            f"DQ failed: YouTube daily insight data has {int(invalid_net)} inconsistent net subscriber rows."
        )

    dup_ratio = _duplicate_ratio(df, ["date"])
    if dup_ratio > 0:
        raise ValueError(
            f"DQ failed: YouTube daily insight duplicate key ratio {dup_ratio:.2%}."
        )


def validate_youtube_media_insight_dataframe(df: pd.DataFrame) -> None:
    """Validate transformed YouTube per-content snapshots before load."""
    if df.empty:
        return

    missing_key = df[["date", "video_id", "published_at"]].isna().any(axis=1).sum()
    if missing_key:
        raise ValueError(
            f"DQ failed: YouTube media insight has {int(missing_key)} rows with missing keys."
        )

    invalid_dates = (df["date"] < pd.Timestamp("2005-01-01").date()).sum()
    if invalid_dates:
        raise ValueError(
            f"DQ failed: YouTube media insight has {int(invalid_dates)} invalid dates."
        )

    metric_columns = [
        "views",
        "watch_hours",
        "average_view_percentage",
        "likes",
        "comments",
        "shares",
        "subscribers_gained",
    ]
    negative_metric = (
        df[metric_columns]
        .apply(lambda column: pd.to_numeric(column, errors="coerce") < 0)
        .any(axis=1)
        .sum()
    )
    if negative_metric:
        raise ValueError(
            f"DQ failed: YouTube media insight has {int(negative_metric)} rows with negative metrics."
        )

    dup_ratio = _duplicate_ratio(df, ["video_id"])
    if dup_ratio > 0:
        raise ValueError(
            f"DQ failed: YouTube media insight duplicate key ratio {dup_ratio:.2%}."
        )


def validate_instagram_media_insights_dataframe(df: pd.DataFrame) -> None:
    """Validate transformed Instagram post/reels media insights before load."""
    if df.empty:
        return

    missing_key = df[["date", "media_id"]].isna().any(axis=1).sum()
    if missing_key:
        raise ValueError(
            f"DQ failed: Instagram media insights data has {int(missing_key)} rows with missing keys."
        )

    invalid_dates = ((df["date"].isna()) | (df["date"] < MIN_HISTORICAL_DATE)).sum()
    if invalid_dates:
        raise ValueError(
            f"DQ failed: Instagram media insights data has {int(invalid_dates)} rows with invalid dates."
        )

    invalid_product_type = (~df["media_product_type"].isin(["FEED", "REELS"])).sum()
    if invalid_product_type:
        raise ValueError(
            f"DQ failed: Instagram media insights data has {int(invalid_product_type)} unsupported media types."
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
    negative_metric = (
        df[metric_columns]
        .apply(lambda column: pd.to_numeric(column, errors="coerce").fillna(0) < 0)
        .any(axis=1)
        .sum()
    )
    if negative_metric:
        raise ValueError(
            f"DQ failed: Instagram media insights data has {int(negative_metric)} rows with negative metrics."
        )

    dup_ratio = _duplicate_ratio(df, ["media_id"])
    if dup_ratio > 0:
        raise ValueError(f"DQ failed: Instagram media insights duplicate media_id ratio {dup_ratio:.2%}.")


def validate_facebook_page_insights_dataframe(df: pd.DataFrame) -> None:
    """Validate transformed Facebook Page daily insights before load."""
    if df.empty:
        return

    missing_key = df[["page_id", "date"]].isna().any(axis=1).sum()
    if missing_key:
        raise ValueError(
            f"DQ failed: Facebook Page insights data has {int(missing_key)} rows with missing keys."
        )

    invalid_dates = ((df["date"].isna()) | (df["date"] < MIN_HISTORICAL_DATE)).sum()
    if invalid_dates:
        raise ValueError(
            f"DQ failed: Facebook Page insights data has {int(invalid_dates)} rows with invalid dates."
        )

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
        "page_views_total",
    ]
    negative_metric = (
        df[metric_columns]
        .apply(lambda column: pd.to_numeric(column, errors="coerce").fillna(0) < 0)
        .any(axis=1)
        .sum()
    )
    if negative_metric:
        raise ValueError(
            f"DQ failed: Facebook Page insights data has {int(negative_metric)} rows with negative metrics."
        )

    dup_ratio = _duplicate_ratio(df, ["page_id", "date"])
    if dup_ratio > 0:
        raise ValueError(f"DQ failed: Facebook Page insights duplicate key ratio {dup_ratio:.2%}.")


def validate_facebook_page_media_insights_dataframe(df: pd.DataFrame) -> None:
    """Validate transformed Facebook Page post/media insights before load."""
    if df.empty:
        return

    missing_key = df[["page_id", "date", "post_id"]].isna().any(axis=1).sum()
    if missing_key:
        raise ValueError(
            f"DQ failed: Facebook Page media insights data has {int(missing_key)} rows with missing keys."
        )

    invalid_dates = ((df["date"].isna()) | (df["date"] < MIN_HISTORICAL_DATE)).sum()
    if invalid_dates:
        raise ValueError(
            f"DQ failed: Facebook Page media insights data has {int(invalid_dates)} rows with invalid dates."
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
    negative_metric = (
        df[metric_columns]
        .apply(lambda column: pd.to_numeric(column, errors="coerce").fillna(0) < 0)
        .any(axis=1)
        .sum()
    )
    if negative_metric:
        raise ValueError(
            f"DQ failed: Facebook Page media insights data has {int(negative_metric)} rows with negative metrics."
        )

    dup_ratio = _duplicate_ratio(df, ["post_id"])
    if dup_ratio > 0:
        raise ValueError(f"DQ failed: Facebook Page media insights duplicate post_id ratio {dup_ratio:.2%}.")


