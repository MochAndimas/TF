"""Characterize YouTube extraction using synthetic API responses."""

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


def test_youtube_daily_maps_metrics_and_reports_error(monkeypatch):
    async def scenario():
        extractor = ExternalApiExtractor.__new__(ExternalApiExtractor)
        extractor._refresh_youtube_access_token = AsyncMock(return_value="synthetic")
        payload = {"columnHeaders": [{"name": name} for name in (
            "day", "views", "estimatedMinutesWatched", "subscribersGained", "subscribersLost")],
                   "rows": [["2026-11-01", 42, 120, 5, 2]]}
        FakeClient.get = AsyncMock(return_value=SimpleNamespace(status_code=200, json=lambda: payload))
        monkeypatch.setattr(extract.httpx, "AsyncClient", FakeClient)
        rows = await extractor.fetch_youtube_daily_insight(date(2026, 11, 1), date(2026, 11, 1))
        assert rows == [{"date": "2026-11-01", "views": 42, "watch_hours": 2,
                         "subscribers_gained": 5, "subscribers_lost": 2, "net_subscribers": 3,
                         "likes": 0, "comments": 0, "shares": 0, "average_view_duration": 0}]
        FakeClient.get = AsyncMock(return_value=SimpleNamespace(
            status_code=403, json=lambda: {"error": {"message": "synthetic failure"}}))
        with pytest.raises(ValueError, match="YouTube Analytics request failed: synthetic failure"):
            await extractor.fetch_youtube_daily_insight(date(2026, 11, 1), date(2026, 11, 1))

    asyncio.run(scenario())


def test_youtube_uploads_filter_dates_and_use_pagination():
    async def scenario():
        extractor = ExternalApiExtractor.__new__(ExternalApiExtractor)
        pages = [{"items": [{"snippet": {"title": "Later", "publishedAt": "2026-11-02T00:00:00Z",
                                          "resourceId": {"videoId": "b"}}}], "nextPageToken": "next"},
                 {"items": [{"snippet": {"title": "Earlier", "publishedAt": "2026-11-01T00:00:00Z",
                                          "resourceId": {"videoId": "a"}}}]}]
        client = SimpleNamespace(get=AsyncMock(side_effect=[
            SimpleNamespace(status_code=200, json=lambda page=page: page) for page in pages]))
        rows = await extractor._youtube_upload_rows(client=client, access_token="synthetic",
                                                    uploads_playlist_id="playlist",
                                                    start_date=date(2026, 11, 1), end_date=date(2026, 11, 2))
        assert [row["video_id"] for row in rows] == ["b", "a"]
        assert client.get.await_args_list[1].kwargs["params"]["pageToken"] == "next"
        assert rows[0]["permalink"] == "https://www.youtube.com/watch?v=b"

    asyncio.run(scenario())


def test_youtube_media_enrichment_and_order(monkeypatch):
    async def scenario():
        extractor = ExternalApiExtractor.__new__(ExternalApiExtractor)
        extractor.youtube_channel_id = "synthetic"
        extractor.youtube_media_insight_concurrency = 2
        extractor._refresh_youtube_access_token = AsyncMock(return_value="token")
        extractor._youtube_uploads_playlist_id = AsyncMock(return_value="playlist")
        extractor._youtube_upload_rows = AsyncMock(return_value=[
            {"date": "2026-11-02", "video_id": "b"}, {"date": "2026-11-01", "video_id": "a"}])
        extractor._youtube_video_analytics = AsyncMock(return_value={"views": 3})
        monkeypatch.setattr(extract.httpx, "AsyncClient", FakeClient)
        rows = await extractor.fetch_youtube_media_insight(date(2026, 11, 1), date(2026, 11, 2))
        assert rows == [{"date": "2026-11-01", "video_id": "a", "views": 3},
                        {"date": "2026-11-02", "video_id": "b", "views": 3}]
        assert extractor._youtube_video_analytics.await_count == 2

    asyncio.run(scenario())
