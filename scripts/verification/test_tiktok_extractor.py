"""Characterize TikTok extraction with synthetic API responses."""

import asyncio
from datetime import date
from types import SimpleNamespace
from unittest.mock import AsyncMock

import pytest

from app.etl import extract
from app.etl.extract import ExternalApiExtractor


class FakeClient:
    def __init__(self, **_kwargs):
        pass

    async def __aenter__(self):
        return self

    async def __aexit__(self, *args):
        return None


def test_request_refreshes_once_and_preserves_error_behavior():
    async def scenario():
        extractor = ExternalApiExtractor.__new__(ExternalApiExtractor)
        extractor._refresh_tiktok_access_token = AsyncMock(return_value="new-token")
        responses = [SimpleNamespace(status_code=401, json=lambda: {}),
                     SimpleNamespace(status_code=200, json=lambda: {"error": {"code": "ok"}, "data": {}})]
        headers = []

        async def request(_method, _url, **kwargs):
            headers.append(kwargs["headers"]["Authorization"])
            return responses.pop(0)

        client = SimpleNamespace(request=request)
        payload, token = await extractor._tiktok_request(client, "GET", "synthetic", access_token="old-token")
        assert payload["error"]["code"] == "ok"
        assert token == "new-token"
        assert headers == ["Bearer old-token", "Bearer new-token"]
        extractor._refresh_tiktok_access_token.assert_awaited_once()
        client.request = AsyncMock(return_value=SimpleNamespace(
            status_code=400, json=lambda: {"error": {"code": "bad", "message": "synthetic failure"}}))
        with pytest.raises(ValueError, match=r"TikTok request failed \(400\): synthetic failure"):
            await extractor._tiktok_request(client, "GET", "synthetic", access_token="token")

    asyncio.run(scenario())


def test_video_totals_follow_pagination_and_refresh_token():
    async def scenario():
        extractor = ExternalApiExtractor.__new__(ExternalApiExtractor)
        extractor.tiktok_video_list_max_pages = 3
        extractor._tiktok_request = AsyncMock(side_effect=[
            ({"data": {"videos": [{"view_count": 10, "like_count": 2}], "has_more": True, "cursor": 7}}, "new"),
            ({"data": {"videos": [{"view_count": 5, "comment_count": 3, "share_count": 1}], "has_more": False}}, "new"),
        ])
        totals, token = await extractor._fetch_tiktok_video_totals(client=object(), access_token="old")
        assert totals == {"views": 15, "likes": 2, "comments": 3, "shares": 1}
        assert token == "new"
        assert extractor._tiktok_request.await_args_list[1].kwargs["json"]["cursor"] == 7
        assert extractor._tiktok_request.await_args_list[1].kwargs["access_token"] == "new"

    asyncio.run(scenario())


def test_account_snapshot_and_video_window(monkeypatch):
    async def scenario():
        day = date(2026, 11, 1)
        extractor = ExternalApiExtractor.__new__(ExternalApiExtractor)
        extractor._load_managed_secret = AsyncMock(return_value="synthetic")
        extractor._fetch_tiktok_user_info = AsyncMock(return_value=({"follower_count": 50, "likes_count": 12,
                                                                    "video_count": 3}, "token"))
        extractor._fetch_tiktok_video_totals = AsyncMock(return_value=(
            {"views": 100, "likes": 10, "comments": 3, "shares": 2}, "token"))
        monkeypatch.setattr(extract.httpx, "AsyncClient", FakeClient)
        result = await extractor.fetch_tiktok_insights(day, day)
        assert result == [{"date": "2026-11-01", "followers_snapshot": 50, "total_likes": 12,
                           "video_count": 3, "views": 100, "likes": 10, "comments": 3,
                           "shares": 2, "engagement": 15, "engagement_rate": 15.0}]
        extractor.tiktok_video_list_max_pages = 3
        extractor._tiktok_request = AsyncMock(return_value=({"data": {"videos": [
            {"id": "1", "create_time": "2026-11-01T00:00:00Z", "view_count": 10,
             "like_count": 1, "comment_count": 1, "share_count": 1},
            {"id": "old", "create_time": "2026-10-01T00:00:00Z"}], "has_more": True, "cursor": 5}}, "token"))
        rows, _ = await extractor._fetch_tiktok_video_rows(
            client=object(), access_token="token", start_date=day, end_date=day)
        assert len(rows) == 1 and rows[0]["video_id"] == "1"
        assert rows[0]["engagement"] == 3 and rows[0]["engagement_rate"] == 30
        assert extractor._tiktok_request.await_count == 1

    asyncio.run(scenario())
