"""Characterize TikTok pipeline windows and transactions using temporary SQLite."""

import asyncio
from datetime import date, timedelta
from types import SimpleNamespace
from unittest.mock import AsyncMock

import pytest
from fastapi import HTTPException
from sqlalchemy import select
from sqlalchemy.ext.asyncio import async_sessionmaker, create_async_engine

import app.db.models  # noqa: F401
from app.db.base import SqliteBase
from app.db.models.external_api import StgAdsRaw, TikTokInsights, TikTokMediaInsights
from app.etl.pipeline_core import DateWindowPipelineRunner
from app.etl.pipelines import GoogleSheetApi


def account_row(day):
    return {"date": day.isoformat(), "followers_snapshot": 50, "total_likes": 12, "video_count": 3,
            "views": 100, "likes": 10, "comments": 3, "shares": 2, "engagement": 15,
            "engagement_rate": 15.0}


MEDIA_ROW = {"date": "2026-11-01", "video_id": "v1", "created_at": "2026-11-01T00:00:00Z",
             "description": "video", "permalink": "https://example.com/v1", "cover_image_url": "",
             "duration": 5, "views": 100, "likes": 10, "comments": 3, "shares": 2,
             "engagement": 15, "engagement_rate": 15.0}


@pytest.mark.parametrize("source,model", [
    ("tiktok_insights", TikTokInsights), ("tiktok_media_insights", TikTokMediaInsights),
])
def test_tiktok_pipeline_staging_idempotency_and_empty(tmp_path, source, model):
    async def scenario():
        engine = create_async_engine(f"sqlite+aiosqlite:///{(tmp_path / 'test.db').as_posix()}")
        try:
            async with engine.begin() as connection:
                await connection.run_sync(SqliteBase.metadata.create_all)
            factory = async_sessionmaker(engine, expire_on_commit=False)
            pipeline = GoogleSheetApi.__new__(GoogleSheetApi)
            DateWindowPipelineRunner.__init__(pipeline)
            day = date.today() if source == "tiktok_insights" else date(2026, 11, 1)
            fetch = AsyncMock(return_value=[account_row(day) if source == "tiktok_insights" else MEDIA_ROW])
            pipeline.extractor = SimpleNamespace(**{f"fetch_{source}": fetch})
            async with factory() as session:
                run = getattr(pipeline, source)
                for _ in range(2):
                    assert await run(session, day, day, "manual", "baseline") == "Data is being updated!"
                assert len((await session.scalars(select(model))).all()) == 1
                staged = (await session.scalars(select(StgAdsRaw).where(StgAdsRaw.run_id == "baseline"))).all()
                assert len(staged) == 2 and all(row.source == source for row in staged)
                fetch.return_value = []
                assert await run(session, day, day, "manual") == "No data found from source."
                assert (await session.scalars(select(model))).all() == []
        finally:
            await engine.dispose()

    asyncio.run(scenario())


def test_tiktok_snapshot_preserves_prior_day_despite_manual_window(tmp_path):
    async def scenario():
        engine = create_async_engine(f"sqlite+aiosqlite:///{(tmp_path / 'history.db').as_posix()}")
        try:
            async with engine.begin() as connection:
                await connection.run_sync(SqliteBase.metadata.create_all)
            factory = async_sessionmaker(engine, expire_on_commit=False)
            pipeline = GoogleSheetApi.__new__(GoogleSheetApi)
            DateWindowPipelineRunner.__init__(pipeline)
            today = date.today()
            previous = today - timedelta(days=1)
            pipeline.extractor = SimpleNamespace(fetch_tiktok_insights=AsyncMock(return_value=[account_row(today)]))
            async with factory() as session:
                session.add(TikTokInsights(**{**account_row(previous), "date": previous, "pull_date": previous}))
                await session.commit()
                assert await pipeline.tiktok_insights(session, previous, today, "manual") == "Data is being updated!"
                days = (await session.scalars(select(TikTokInsights.date).order_by(TikTokInsights.date))).all()
                assert days == [previous, today]
                pipeline.extractor.fetch_tiktok_insights.assert_awaited_once_with(start_date=today, end_date=today)
        finally:
            await engine.dispose()

    asyncio.run(scenario())


@pytest.mark.parametrize("source,model", [
    ("tiktok_insights", TikTokInsights), ("tiktok_media_insights", TikTokMediaInsights),
])
def test_tiktok_failed_load_restores_target_and_keeps_staging(tmp_path, monkeypatch, source, model):
    from app.etl import tiktok_pipeline

    async def scenario():
        engine = create_async_engine(f"sqlite+aiosqlite:///{(tmp_path / 'rollback.db').as_posix()}")
        try:
            async with engine.begin() as connection:
                await connection.run_sync(SqliteBase.metadata.create_all)
            factory = async_sessionmaker(engine, expire_on_commit=False)
            pipeline = GoogleSheetApi.__new__(GoogleSheetApi)
            DateWindowPipelineRunner.__init__(pipeline)
            day = date.today() if source == "tiktok_insights" else date(2026, 11, 1)
            raw = account_row(day) if source == "tiktok_insights" else MEDIA_ROW
            pipeline.extractor = SimpleNamespace(**{f"fetch_{source}": AsyncMock(return_value=[raw])})
            async with factory() as session:
                run = getattr(pipeline, source)
                await run(session, day, day, "manual")

                async def fail_load(_session, _rows):
                    raise RuntimeError("synthetic failure")

                monkeypatch.setattr(tiktok_pipeline, f"upsert_{source}_rows", fail_load)
                with pytest.raises(HTTPException) as error:
                    await run(session, day, day, "manual", "failure")
                assert error.value.status_code == 500 and "synthetic failure" in error.value.detail
            async with factory() as observer:
                assert len((await observer.scalars(select(model))).all()) == 1
                assert len((await observer.scalars(select(StgAdsRaw).where(StgAdsRaw.run_id == "failure"))).all()) == 1
        finally:
            await engine.dispose()

    asyncio.run(scenario())
