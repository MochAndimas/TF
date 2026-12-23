"""Characterize social data-quality rules with synthetic dataframes."""

from datetime import date, datetime

import pandas as pd
import pytest

from app.etl import quality


VALIDATORS = [
    quality.validate_instagram_insights_dataframe,
    quality.validate_instagram_media_insights_dataframe,
    quality.validate_facebook_page_insights_dataframe,
    quality.validate_facebook_page_media_insights_dataframe,
    quality.validate_tiktok_insights_dataframe,
    quality.validate_tiktok_media_insights_dataframe,
    quality.validate_youtube_daily_insight_dataframe,
    quality.validate_youtube_media_insight_dataframe,
]


def valid_row():
    metrics = (  # noqa: SIM905 - compact list of synthetic metric names
        "total_followers new_followers unfollowers total_engagement likes comments shares saves reach views "
        "reels_watch_time reels_avg_watch_time profile_visits follows page_fans page_fan_adds page_fan_removes "
        "page_impressions page_impressions_unique page_impressions_paid page_impressions_organic_v2 "
        "page_post_engagements reaction_like reaction_love reaction_wow reaction_haha reaction_sorry "
        "reaction_anger page_video_views page_views_total post_media_view post_clicks post_video_views "
        "post_video_view_time post_video_avg_time_watched post_video_length followers_snapshot total_likes "
        "video_count engagement engagement_rate duration watch_hours subscribers_gained subscribers_lost "
        "net_subscribers average_view_duration average_view_percentage"
    ).split()
    return {**dict.fromkeys(metrics, 0), "date": date(2026, 11, 1), "page_id": "p", "post_id": "post",
            "media_id": "media", "media_product_type": "FEED", "video_id": "video",
            "created_at": datetime(2026, 11, 1), "published_at": datetime(2026, 11, 1)}


@pytest.mark.parametrize("validator", VALIDATORS)
def test_social_quality_accepts_valid_and_rejects_duplicates(validator):
    validator(pd.DataFrame())
    row = valid_row()
    validator(pd.DataFrame([row]))
    with pytest.raises(ValueError, match="duplicate"):
        validator(pd.DataFrame([row, row]))


def test_youtube_daily_signed_likes_and_net_subscriber_contract():
    row = {**valid_row(), "likes": -2, "subscribers_gained": 5, "subscribers_lost": 2, "net_subscribers": 3}
    quality.validate_youtube_daily_insight_dataframe(pd.DataFrame([row]))
    with pytest.raises(ValueError, match="inconsistent net subscriber"):
        quality.validate_youtube_daily_insight_dataframe(pd.DataFrame([{**row, "net_subscribers": 4}]))


def test_tiktok_media_rejects_inconsistent_engagement():
    row = {**valid_row(), "likes": 1, "comments": 2, "shares": 3, "engagement": 7}
    with pytest.raises(ValueError, match="inconsistent engagement"):
        quality.validate_tiktok_media_insights_dataframe(pd.DataFrame([row]))
