"""Characterize social analytics transformations using synthetic data."""

from datetime import date

import pytest

from app.etl.transform import (
    parse_facebook_page_insights_dataframe,
    parse_facebook_page_media_insights_dataframe,
    parse_instagram_insights_dataframe,
    parse_instagram_media_insights_dataframe,
    parse_tiktok_insights_dataframe,
    parse_tiktok_media_insights_dataframe,
    parse_youtube_daily_insight_dataframe,
    parse_youtube_media_insight_dataframe,
)


@pytest.mark.parametrize("parser", [
    parse_instagram_insights_dataframe,
    parse_instagram_media_insights_dataframe,
    parse_facebook_page_insights_dataframe,
    parse_facebook_page_media_insights_dataframe,
    parse_tiktok_insights_dataframe,
    parse_tiktok_media_insights_dataframe,
    parse_youtube_daily_insight_dataframe,
    parse_youtube_media_insight_dataframe,
])
def test_social_parsers_reject_missing_columns_and_accept_empty(parser):
    assert parser([]).empty
    with pytest.raises(ValueError, match="Missing columns"):
        parser([{"date": "2026-11-01"}])


def test_instagram_daily_sorts_and_normalizes_metrics():
    base = {"total_followers": "100", "new_followers": "2", "unfollowers": None,
            "total_engagement": "7", "likes": "3", "comments": "2", "shares": "1", "saves": "1"}
    result = parse_instagram_insights_dataframe([
        {**base, "date": "2026-11-02"}, {**base, "date": "2026-11-01"},
        {**base, "date": "invalid"},
    ]).to_dict("records")
    assert [row["date"] for row in result] == [date(2026, 11, 1), date(2026, 11, 2)]
    assert result[0]["total_followers"] == 100 and result[0]["unfollowers"] == 0


def test_tiktok_media_keeps_latest_duplicate_and_filters_invalid():
    base = {"date": "2026-11-01", "video_id": " video ", "created_at": "2026-11-01T01:00:00Z",
            "description": " d ", "permalink": " url ", "cover_image_url": " image ", "duration": "1",
            "views": "10", "likes": "1", "comments": "2", "shares": "3", "engagement": "6",
            "engagement_rate": "60"}
    result = parse_tiktok_media_insights_dataframe([
        base, {**base, "created_at": "2026-11-01T02:00:00Z", "views": "20"},
        {**base, "video_id": ""},
    ]).to_dict("records")
    assert len(result) == 1 and result[0]["video_id"] == "video" and result[0]["views"] == 20
    assert result[0]["engagement_rate"] == 60.0


def test_youtube_media_normalizes_type_and_keeps_latest_duplicate():
    base = {"date": "2026-11-01", "video_id": "id", "title": " title ",
            "published_at": "2026-11-01T01:00:00Z", "content_type": "shorts", "thumbnail_url": None,
            "permalink": "url", "views": "10", "watch_hours": "1.5", "average_view_percentage": "50",
            "likes": "1", "comments": "2", "shares": "3", "subscribers_gained": "4"}
    result = parse_youtube_media_insight_dataframe([
        base, {**base, "published_at": "2026-11-01T02:00:00Z", "views": "20"},
    ]).to_dict("records")
    assert len(result) == 1 and result[0]["views"] == 20
    assert result[0]["content_type"] == "SHORTS" and result[0]["watch_hours"] == 1.5


def test_meta_media_filtering_and_duplicate_behavior():
    instagram = {"date": "2026-11-01", "media_id": "m", "media_type": "image",
                 "media_product_type": "feed", "timestamp": "2026-11-01T00:00:00Z",
                 "caption": None, "permalink": None, "media_url": None, "thumbnail_url": None,
                 **{key: "1" for key in ("likes", "comments", "shares", "saves", "reach", "views",
                                             "reels_watch_time", "reels_avg_watch_time", "profile_visits",
                                             "follows", "total_engagement")}}
    ig_rows = parse_instagram_media_insights_dataframe([
        instagram, {**instagram, "likes": "7"}, {**instagram, "media_id": "other", "media_product_type": "story"},
    ]).to_dict("records")
    assert len(ig_rows) == 1 and ig_rows[0]["likes"] == 7 and ig_rows[0]["media_product_type"] == "FEED"
    facebook = {"page_id": "p", "date": "2026-11-01", "post_id": "post", "post_type": "photo",
                "status_type": None, "created_time": "2026-11-01T00:00:00Z", "message": None,
                "permalink_url": None, "full_picture": None,
                **{key: "1" for key in ("likes", "comments", "shares", "reaction_like", "reaction_love",
                                         "reaction_wow", "reaction_haha", "reaction_sorry", "reaction_anger",
                                         "post_media_view", "post_clicks", "post_video_views", "post_video_view_time",
                                         "post_video_avg_time_watched", "post_video_length", "total_engagement")}}
    fb_rows = parse_facebook_page_media_insights_dataframe([
        facebook, {**facebook, "likes": "5"}, {**facebook, "post_id": ""},
    ]).to_dict("records")
    assert len(fb_rows) == 1 and fb_rows[0]["likes"] == 5 and fb_rows[0]["post_type"] == "PHOTO"
