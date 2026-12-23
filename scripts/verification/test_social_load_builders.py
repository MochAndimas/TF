"""Characterize social row builders using synthetic dataframes."""

from datetime import date, datetime

import pandas as pd
import pytest

from app.etl import load


BUILDERS = [
    (load.build_instagram_insights_rows, "total_followers"),
    (load.build_instagram_media_insights_rows, "media_id"),
    (load.build_facebook_page_insights_rows, "page_id"),
    (load.build_facebook_page_media_insights_rows, "post_id"),
    (load.build_tiktok_insights_rows, "followers_snapshot"),
    (load.build_tiktok_media_insights_rows, "video_id"),
    (load.build_youtube_daily_insight_rows, "net_subscribers"),
    (load.build_youtube_media_insight_rows, "video_id"),
]


def input_row():
    metrics = (  # noqa: SIM905 - compact list of synthetic metric names
        "total_followers new_followers unfollowers total_engagement likes comments shares saves reach views "
        "reels_watch_time reels_avg_watch_time profile_visits follows page_fans page_fan_adds page_fan_removes "
        "page_impressions page_impressions_unique page_impressions_paid page_impressions_organic_v2 "
        "page_post_engagements reaction_like reaction_love reaction_wow reaction_haha reaction_sorry "
        "reaction_anger page_video_views page_video_view_time page_views_total post_media_view post_clicks "
        "post_video_views post_video_view_time post_video_avg_time_watched post_video_length followers_snapshot "
        "total_likes video_count engagement engagement_rate duration watch_hours subscribers_gained "
        "subscribers_lost net_subscribers average_view_duration average_view_percentage"
    ).split()
    return {**dict.fromkeys(metrics, 2), "date": date(2026, 11, 1), "page_id": "page", "post_id": "post",
            "media_id": "media", "media_type": "IMAGE", "media_product_type": "FEED", "video_id": "video",
            "post_type": "PHOTO",
            "timestamp": datetime(2026, 11, 1), "created_time": datetime(2026, 11, 1),
            "created_at": pd.Timestamp("2026-11-01T00:00:00Z"),
            "published_at": pd.Timestamp("2026-11-01T00:00:00Z"), "title": "title", "content_type": "SHORTS",
            "thumbnail_url": None, "caption": None, "permalink": "url", "media_url": None,
            "description": "description", "cover_image_url": "image", "status_type": None,
            "message": None, "permalink_url": None, "full_picture": None}


@pytest.mark.parametrize("builder,identifier", BUILDERS)
def test_social_builder_preserves_fields_and_pull_date(builder, identifier):
    pull_date = date(2026, 11, 2)
    assert builder(pd.DataFrame(), pull_date) == []
    output = builder(pd.DataFrame([input_row()]), pull_date)
    assert len(output) == 1
    assert output[0][identifier] == input_row()[identifier]
    assert output[0]["date"] == date(2026, 11, 1)
    assert output[0]["pull_date"] == pull_date


def test_video_builders_strip_timezone_and_keep_optional_fields():
    frame = pd.DataFrame([input_row()])
    youtube = load.build_youtube_media_insight_rows(frame, date(2026, 11, 2))[0]
    tiktok = load.build_tiktok_media_insights_rows(frame, date(2026, 11, 2))[0]
    assert youtube["published_at"].tzinfo is None and youtube["thumbnail_url"] is None
    assert tiktok["created_at"].tzinfo is None and tiktok["engagement_rate"] == 2.0
