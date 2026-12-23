"""Characterize Instagram hashtag and best-time analytics payloads."""

import pandas as pd

from app.api.v1.functions import fetch_instagram


def media_frame():
    return pd.DataFrame([
        {"media_id": "a", "caption": "#News #news #Tips", "timestamp": "2026-11-02 09:10:00",
         "total_engagement": 10, "reach": 100, "views": 120, "likes": 7,
         "comments": 1, "shares": 1, "saves": 1, "profile_visits": 2, "follows": 1},
        {"media_id": "b", "caption": "#NEWS", "timestamp": "2026-11-02 09:30:00",
         "total_engagement": 20, "reach": 100, "views": 150, "likes": 14,
         "comments": 2, "shares": 2, "saves": 2, "profile_visits": 3, "follows": 2},
        {"media_id": "c", "caption": "#Tips", "timestamp": "2026-11-03 13:00:00",
         "total_engagement": 50, "reach": 100, "views": 100, "likes": 40,
         "comments": 4, "shares": 3, "saves": 3, "profile_visits": 0, "follows": 0},
    ])


def test_hashtags_are_deduplicated_and_ranked():
    assert fetch_instagram._extract_hashtags("#News #news x#hidden #Tips") == ["#news", "#tips"]
    rows = fetch_instagram._hashtag_rows_payload(media_frame())
    assert [row["hashtag"] for row in rows] == ["#tips", "#news"]
    assert rows[0]["post_count"] == 2 and rows[0]["total_engagement"] == 60
    assert rows[0]["avg_engagement_per_post"] == 30 and rows[0]["engagement_rate"] == 30
    assert fetch_instagram._hashtag_rows_payload(pd.DataFrame()) == []


def test_best_time_preserves_minimum_post_rule_and_empty_shape():
    result = fetch_instagram._best_time_rows_payload(media_frame())
    assert result["summary"] == {
        "best_day": "Tuesday", "best_hour": "13:00", "best_slot": "Monday 09:00",
        "best_slot_post_count": 2, "best_slot_engagement_rate": 15.0,
        "best_slot_avg_engagement": 15.0, "min_posts": 2,
    }
    assert [(row["slot_label"], row["post_count"]) for row in result["rows"]] == [
        ("Monday 09:00", 2), ("Tuesday 13:00", 1),
    ]
    assert fetch_instagram._best_time_rows_payload(pd.DataFrame()) == fetch_instagram._best_time_empty_payload()
