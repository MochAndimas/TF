"""Compare social analytics with a sanitized, pre-refactor snapshot."""

import asyncio
import json
from datetime import date, datetime
from pathlib import Path
from unittest.mock import AsyncMock

import app.db.models  # noqa: F401
import pytest
from sqlalchemy.ext.asyncio import async_sessionmaker, create_async_engine
from sqlalchemy.pool import StaticPool

from app.api.v1.functions.fetch_facebook import fetch_facebook_analytics_payload
from app.api.v1.functions.fetch_instagram import fetch_instagram_analytics_payload
from app.api.v1.functions.fetch_tiktok import fetch_tiktok_analytics_payload
from app.api.v1.functions.fetch_youtube import fetch_youtube_analytics_payload
from app.db.base import SqliteBase
from app.db.models.external_api import (
    FacebookPageInsights, FacebookPageMediaInsights, TikTokInsights,
    TikTokMediaInsights, YouTubeDailyInsight, YouTubeMediaInsight, InstagramInsights,
)


SNAPSHOT = Path(__file__).parent / "fixtures" / "social_contract_baseline.json"
DAY = date(2026, 11, 2)
PREVIOUS = date(2026, 11, 1)


async def collect_contracts():
    engine = create_async_engine("sqlite+aiosqlite:///:memory:", poolclass=StaticPool)
    try:
        async with engine.begin() as connection:
            await connection.run_sync(SqliteBase.metadata.create_all)
        factory = async_sessionmaker(engine, expire_on_commit=False)
        async with factory() as session:
            session.add_all([
                FacebookPageInsights(page_id="page", date=DAY, pull_date=DAY, page_fans=100,
                                     page_post_engagements=9, reaction_like=5),
                FacebookPageMediaInsights(page_id="page", date=DAY, pull_date=DAY, post_id="post",
                                          post_type="VIDEO", reaction_like=4, total_engagement=6),
                TikTokInsights(date=PREVIOUS, pull_date=DAY, followers_snapshot=40, views=20),
                TikTokInsights(date=DAY, pull_date=DAY, followers_snapshot=60, views=30, likes=4),
                TikTokMediaInsights(date=DAY, pull_date=DAY, video_id="video", views=30, likes=4),
                YouTubeDailyInsight(date=DAY, pull_date=DAY, views=30, likes=-2, watch_hours=1.5),
                YouTubeMediaInsight(date=DAY, pull_date=DAY, video_id="video", title="Synthetic",
                                    published_at=datetime(2026, 11, 2), permalink="https://example.invalid",
                                    likes=-2, views=30),
            ])
            await session.commit()
            result = {}
            for name, fetch in (("facebook", fetch_facebook_analytics_payload),
                                ("tiktok", fetch_tiktok_analytics_payload),
                                ("youtube", fetch_youtube_analytics_payload)):
                for case, start, end in (("current", DAY, DAY), ("with_previous", PREVIOUS, DAY),
                                         ("empty", date(2026, 10, 1), date(2026, 10, 1))):
                    result[f"{name}_{case}"] = await fetch(session, start_date=start, end_date=end)
            return json.loads(json.dumps(result, default=str))
    finally:
        await engine.dispose()


def test_social_contracts_match_pre_refactor_baseline():
    expected = json.loads(SNAPSHOT.read_text(encoding="utf-8"))
    assert asyncio.run(collect_contracts()) == expected


@pytest.mark.parametrize("fetch", [fetch_instagram_analytics_payload, fetch_facebook_analytics_payload, fetch_tiktok_analytics_payload,
                                   fetch_youtube_analytics_payload])
def test_social_database_error_is_propagated(fetch):
    session = AsyncMock()
    session.execute.side_effect = RuntimeError("synthetic read failure")
    with pytest.raises(RuntimeError, match="synthetic read failure"):
        asyncio.run(fetch(session, start_date=DAY, end_date=DAY))


def test_social_current_and_previous_metrics_preserve_platform_meaning():
    async def scenario():
        engine = create_async_engine("sqlite+aiosqlite:///:memory:", poolclass=StaticPool)
        try:
            async with engine.begin() as connection:
                await connection.run_sync(SqliteBase.metadata.create_all)
            factory = async_sessionmaker(engine, expire_on_commit=False)
            async with factory() as session:
                for day, amount in ((PREVIOUS, 50), (DAY, 100)):
                    session.add_all([
                        InstagramInsights(date=day, pull_date=DAY, total_followers=amount),
                        FacebookPageInsights(page_id="synthetic", date=day, pull_date=DAY, page_fans=amount),
                        TikTokInsights(date=day, pull_date=DAY, followers_snapshot=amount),
                        YouTubeDailyInsight(date=day, pull_date=DAY, views=amount, likes=-2),
                    ])
                await session.commit()
                for fetch, key in ((fetch_instagram_analytics_payload, "total_followers"),
                                   (fetch_facebook_analytics_payload, "page_fans"),
                                   (fetch_tiktok_analytics_payload, "followers_snapshot"),
                                   (fetch_youtube_analytics_payload, "views")):
                    payload = await fetch(session, start_date=DAY, end_date=DAY)
                    metrics = payload["metrics"]
                    assert metrics["current_period"]["metrics"][key] == 100
                    assert metrics["previous_period"]["metrics"][key] == 50
                    assert metrics["growth_percentage"][key] == 100.0
                assert (await fetch_youtube_analytics_payload(session, start_date=DAY, end_date=DAY))["daily_rows"][0]["likes"] == -2
        finally:
            await engine.dispose()

    asyncio.run(scenario())
