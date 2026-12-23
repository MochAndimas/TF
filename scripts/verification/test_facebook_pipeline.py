"""Characterize Facebook Page pipelines with synthetic rows and temporary SQLite."""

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
from app.db.models.external_api import FacebookPageInsights, FacebookPageMediaInsights, StgAdsRaw
from app.etl.pipeline_core import DateWindowPipelineRunner
from app.etl.pipelines import GoogleSheetApi


DAILY_METRICS = ("page_fans page_fan_adds page_fan_removes page_impressions page_impressions_unique "  # noqa: SIM905
                 "page_impressions_paid page_impressions_organic_v2 page_post_engagements reaction_like "
                 "reaction_love reaction_wow reaction_haha reaction_sorry reaction_anger page_video_views "
                 "page_video_view_time page_views_total").split()
MEDIA_METRICS = ("likes comments shares reaction_like reaction_love reaction_wow reaction_haha reaction_sorry "  # noqa: SIM905
                 "reaction_anger post_media_view post_clicks post_video_views post_video_view_time "
                 "post_video_avg_time_watched post_video_length total_engagement").split()
CASES = [
    ("facebook_page_insights", FacebookPageInsights,
     [{"page_id": "page", "date": "2026-11-01", **dict.fromkeys(DAILY_METRICS, 2)}]),
    ("facebook_page_media_insights", FacebookPageMediaInsights,
     [{"page_id": "page", "date": "2026-11-01", "post_id": "post", "post_type": "PHOTO",
       "status_type": None, "created_time": "2026-11-01T00:00:00Z", "message": None,
       "permalink_url": None, "full_picture": None, **dict.fromkeys(MEDIA_METRICS, 2)}]),
]


@pytest.mark.parametrize("source,model,raw", CASES)
def test_facebook_pipeline_staging_idempotency_and_empty(tmp_path, source, model, raw):
    async def scenario():
        engine = create_async_engine(f"sqlite+aiosqlite:///{(tmp_path / 'facebook.db').as_posix()}")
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
def test_facebook_failed_load_restores_target_and_keeps_staging(tmp_path, monkeypatch, source, model, raw):
    from app.etl import facebook_page_pipeline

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

                monkeypatch.setattr(facebook_page_pipeline, f"upsert_{source}_rows", fail_load)
                with pytest.raises(HTTPException) as error:
                    await run(session, day, day, "manual", "failure")
                assert error.value.status_code == 500 and "synthetic failure" in error.value.detail
            async with factory() as observer:
                assert len((await observer.scalars(select(model))).all()) == 1
                assert len((await observer.scalars(select(StgAdsRaw).where(StgAdsRaw.run_id == "failure"))).all()) == 1
        finally:
            await engine.dispose()

    asyncio.run(scenario())
