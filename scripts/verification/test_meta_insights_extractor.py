"""Characterize Meta daily insights with synthetic provider responses."""

import asyncio
from datetime import date
from types import SimpleNamespace
from unittest.mock import AsyncMock

from app.etl import extract
from app.etl.extract import ExternalApiExtractor


class FakeClient:
    def __init__(self, **_kwargs):
        pass

    async def __aenter__(self):
        return self

    async def __aexit__(self, *args):
        return None


def test_instagram_daily_insights_use_cached_follow_and_media(monkeypatch):
    async def scenario():
        day = date(2026, 11, 1)
        extractor = ExternalApiExtractor.__new__(ExternalApiExtractor)
        extractor._load_managed_secret = AsyncMock(return_value="synthetic")
        extractor.meta_api_version = "v1"
        extractor.instagram_user_id = "me"
        extractor._fetch_instagram_profile = AsyncMock(return_value={"followers_count": 50})
        extractor._fetch_instagram_account_metric_values = AsyncMock(return_value={"follower_count": {day: 2}})
        extractor._fetch_instagram_follow_activity_values = AsyncMock()
        extractor._fetch_instagram_media_engagement_totals = AsyncMock()
        monkeypatch.setattr(extract.httpx, "AsyncClient", FakeClient)
        rows = await extractor.fetch_instagram_insights(
            day, day, cached_follow_activity={day: {"followers": 4, "unfollowers": 1}},
            cached_media_totals={day: {"likes": 2, "comments": 3, "shares": 4, "saves": 5}})
        assert rows == [{"date": "2026-11-01", "total_followers": 50, "new_followers": 4,
                         "unfollowers": 1, "total_engagement": 14, "likes": 2,
                         "comments": 3, "shares": 4, "saves": 5}]
        extractor._fetch_instagram_follow_activity_values.assert_not_awaited()
        extractor._fetch_instagram_media_engagement_totals.assert_not_awaited()

    asyncio.run(scenario())


def test_facebook_daily_insights_resolve_aliases_and_reactions(monkeypatch):
    async def scenario():
        day = date(2026, 11, 1)
        extractor = ExternalApiExtractor.__new__(ExternalApiExtractor)
        extractor._load_managed_secret = AsyncMock(return_value="synthetic")
        extractor.meta_api_version = "v1"
        extractor.facebook_page_id = "page"
        extractor._resolve_facebook_page_access_token = AsyncMock(return_value="page-token")

        async def metrics(**kwargs):
            if kwargs["metric_name"] == "page_fans":
                return {day: 15}
            if kwargs["metric_name"] == "page_actions_post_reactions_total":
                return {day: {"like": 5, "love": 2}}
            return {}

        extractor._fetch_facebook_page_metric_values = AsyncMock(side_effect=metrics)
        monkeypatch.setattr(extract.httpx, "AsyncClient", FakeClient)
        rows = await extractor.fetch_facebook_page_insights(day, day)
        assert len(rows) == 1
        assert (rows[0]["page_id"], rows[0]["page_fans"], rows[0]["reaction_like"],
                rows[0]["reaction_love"]) == ("page", 15, 5, 2)
        names = [call.kwargs["metric_name"] for call in extractor._fetch_facebook_page_metric_values.await_args_list]
        assert names.index("page_follows") < names.index("page_fans")

    asyncio.run(scenario())


def test_facebook_media_pagination_enrichment_and_date_filter(monkeypatch):
    async def scenario():
        day = date(2026, 11, 1)
        extractor = ExternalApiExtractor.__new__(ExternalApiExtractor)
        extractor._load_managed_secret = AsyncMock(return_value="synthetic")
        extractor.meta_api_version = "v1"
        extractor.facebook_page_id = "page"
        extractor.instagram_media_insight_concurrency = 2
        extractor._resolve_facebook_page_access_token = AsyncMock(return_value="page-token")
        extractor._fetch_facebook_post_social_counts = AsyncMock(return_value={"likes": 4, "comments": 2})
        extractor._fetch_facebook_post_insight_metrics = AsyncMock(return_value={"reaction_love": 3})
        pages = [{"data": [{"id": "b", "created_time": "2026-11-01T08:00:00+0000",
                            "shares": {"count": 1}}], "paging": {"next": "next-page"}},
                 {"data": [{"id": "a", "created_time": "2026-11-01T09:00:00+0000"},
                           {"id": "old", "created_time": "2026-10-01T00:00:00+0000"}]}]
        responses = [SimpleNamespace(status_code=200, json=lambda page=page: page) for page in pages]
        FakeClient.get = AsyncMock(side_effect=responses)
        monkeypatch.setattr(extract.httpx, "AsyncClient", FakeClient)
        rows = await extractor.fetch_facebook_page_media_insights(day, day)
        assert [row["post_id"] for row in rows] == ["a", "b"]
        assert rows[0]["total_engagement"] == 9
        assert rows[1]["total_engagement"] == 10
        assert FakeClient.get.await_count == 2
        assert FakeClient.get.await_args_list[1].kwargs["params"] is None

    asyncio.run(scenario())
