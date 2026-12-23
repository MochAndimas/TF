"""Characterize YouTube pipelines with synthetic rows and temporary SQLite."""

import asyncio
from datetime import date
from types import SimpleNamespace
from unittest.mock import AsyncMock

import pytest
from fastapi import HTTPException
from sqlalchemy import select
from sqlalchemy.ext.asyncio import async_sessionmaker, create_async_engine

import app.db.models  # noqa: F401
from app.db.base import SqliteBase
from app.db.models.external_api import StgAdsRaw, YouTubeDailyInsight, YouTubeMediaInsight
from app.etl.pipeline_core import DateWindowPipelineRunner
from app.etl.pipelines import GoogleSheetApi


CASES = [
    ("youtube_daily_insight", YouTubeDailyInsight, [{"date": "2026-11-01", "views": 4, "watch_hours": 1.5,
      "subscribers_gained": 3, "subscribers_lost": 1, "net_subscribers": 2, "likes": -1,
      "comments": 0, "shares": 0, "average_view_duration": 5}]),
    ("youtube_media_insight", YouTubeMediaInsight, [{"date": "2026-11-01", "video_id": "v1", "title": "video",
      "published_at": "2026-11-01T00:00:00Z", "content_type": "SHORTS", "thumbnail_url": None,
      "permalink": "https://example.com/v1", "views": 4, "watch_hours": 1.5,
      "average_view_percentage": 20, "likes": 1, "comments": 0, "shares": 0, "subscribers_gained": 0}]),
]


@pytest.mark.parametrize("source,model,raw", CASES)
def test_youtube_pipeline_staging_idempotency_and_empty(tmp_path, source, model, raw):
    async def scenario():
        engine = create_async_engine(f"sqlite+aiosqlite:///{(tmp_path / 'youtube.db').as_posix()}")
        try:
            async with engine.begin() as connection:
                await connection.run_sync(SqliteBase.metadata.create_all)
            factory = async_sessionmaker(engine, expire_on_commit=False)
            pipeline = GoogleSheetApi.__new__(GoogleSheetApi)
            DateWindowPipelineRunner.__init__(pipeline)
            fetch = AsyncMock(return_value=raw)
            pipeline.extractor = SimpleNamespace(**{f"fetch_{source}": fetch})
            day = date(2026, 11, 1)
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


@pytest.mark.parametrize("source,model,raw", CASES)
def test_youtube_failed_load_restores_target_and_keeps_staging(tmp_path, monkeypatch, source, model, raw):
    from app.etl import youtube_pipeline

    async def scenario():
        engine = create_async_engine(f"sqlite+aiosqlite:///{(tmp_path / 'rollback.db').as_posix()}")
        try:
            async with engine.begin() as connection:
                await connection.run_sync(SqliteBase.metadata.create_all)
            factory = async_sessionmaker(engine, expire_on_commit=False)
            pipeline = GoogleSheetApi.__new__(GoogleSheetApi)
            DateWindowPipelineRunner.__init__(pipeline)
            pipeline.extractor = SimpleNamespace(**{f"fetch_{source}": AsyncMock(return_value=raw)})
            day = date(2026, 11, 1)
            async with factory() as session:
                run = getattr(pipeline, source)
                await run(session, day, day, "manual")

                async def fail_load(_session, _rows):
                    raise RuntimeError("synthetic failure")

                monkeypatch.setattr(youtube_pipeline, f"upsert_{source}_rows", fail_load)
                with pytest.raises(HTTPException) as error:
                    await run(session, day, day, "manual", "failure")
                assert error.value.status_code == 500 and "synthetic failure" in error.value.detail
            async with factory() as observer:
                assert len((await observer.scalars(select(model))).all()) == 1
                assert len((await observer.scalars(select(StgAdsRaw).where(StgAdsRaw.run_id == "failure"))).all()) == 1
        finally:
            await engine.dispose()

    asyncio.run(scenario())
