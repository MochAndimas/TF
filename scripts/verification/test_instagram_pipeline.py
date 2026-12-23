"""Characterize Instagram pipelines using synthetic rows and temporary SQLite."""

import asyncio
from datetime import date
from types import SimpleNamespace
from unittest.mock import AsyncMock

import pandas as pd
import pytest
from fastapi import HTTPException
from sqlalchemy import select
from sqlalchemy.ext.asyncio import async_sessionmaker, create_async_engine

import app.db.models  # noqa: F401
from app.db.base import SqliteBase
from app.db.models.external_api import InstagramInsights, InstagramMediaInsights, StgAdsRaw
from app.etl.load import build_instagram_insights_rows, build_instagram_media_insights_rows
from app.etl.load import upsert_instagram_insights_rows, upsert_instagram_media_insights_rows
from app.etl.pipeline_core import DateWindowPipelineRunner
from app.etl.pipelines import GoogleSheetApi
from scripts.verification.test_social_load_builders import input_row


def account_row(day, followers=50):
    return {"date": day.isoformat(), "total_followers": followers, "new_followers": 2, "unfollowers": 1,
            "total_engagement": 10, "likes": 4, "comments": 3, "shares": 2, "saves": 1}


MEDIA = {"date": "2026-11-01", "media_id": "m1", "media_type": "IMAGE", "media_product_type": "FEED",
         "timestamp": "2026-11-01T00:00:00Z", "caption": None, "permalink": None, "media_url": None,
         "thumbnail_url": None, "likes": 4, "comments": 3, "shares": 2, "saves": 1, "reach": 5,
         "views": 6, "reels_watch_time": 0, "reels_avg_watch_time": 0, "profile_visits": 0,
         "follows": 0, "total_engagement": 10}


@pytest.mark.parametrize("source,model", [
    ("instagram_insights", InstagramInsights), ("instagram_media_insights", InstagramMediaInsights),
])
def test_instagram_pipeline_staging_empty_and_rollback(tmp_path, monkeypatch, source, model):
    from app.etl import instagram_pipeline

    async def scenario():
        engine = create_async_engine(f"sqlite+aiosqlite:///{(tmp_path / 'instagram.db').as_posix()}")
        try:
            async with engine.begin() as connection:
                await connection.run_sync(SqliteBase.metadata.create_all)
            factory = async_sessionmaker(engine, expire_on_commit=False)
            pipeline = GoogleSheetApi.__new__(GoogleSheetApi)
            DateWindowPipelineRunner.__init__(pipeline)
            day = date(2026, 11, 1)
            raw = account_row(day) if source == "instagram_insights" else MEDIA
            fetch = AsyncMock(return_value=[raw])
            pipeline.extractor = SimpleNamespace(**{f"fetch_{source}": fetch})
            async with factory() as session:
                run = getattr(pipeline, source)
                assert await run(session, day, day, "manual", "baseline") == "Data is being updated!"
                assert len((await session.scalars(select(model))).all()) == 1

                async def fail_load(**_kwargs):
                    raise RuntimeError("synthetic failure")

                async def fail_media(_session, _rows):
                    raise RuntimeError("synthetic failure")

                name = f"upsert_{source}_rows"
                with monkeypatch.context() as patch:
                    patch.setattr(instagram_pipeline, name, fail_load if source == "instagram_insights" else fail_media)
                    with pytest.raises(HTTPException) as error:
                        await run(session, day, day, "manual", "failure")
                    assert error.value.status_code == 500 and "synthetic failure" in error.value.detail
                assert len((await session.scalars(select(model))).all()) == 1
                assert len((await session.scalars(select(StgAdsRaw).where(StgAdsRaw.run_id == "failure"))).all()) == 1
                fetch.return_value = []
                assert await run(session, day, day, "manual") == "No data found from source."
                assert (await session.scalars(select(model))).all() == []
        finally:
            await engine.dispose()

    asyncio.run(scenario())


def test_instagram_preserves_followers_and_passes_historical_cached_metrics(tmp_path):
    async def scenario():
        engine = create_async_engine(f"sqlite+aiosqlite:///{(tmp_path / 'cache.db').as_posix()}")
        try:
            async with engine.begin() as connection:
                await connection.run_sync(SqliteBase.metadata.create_all)
            factory = async_sessionmaker(engine, expire_on_commit=False)
            pipeline = GoogleSheetApi.__new__(GoogleSheetApi)
            DateWindowPipelineRunner.__init__(pipeline)
            old, latest = date(2026, 10, 1), date(2026, 11, 15)
            fetch = AsyncMock(return_value=[account_row(old, 999), account_row(latest, 200)])
            pipeline.extractor = SimpleNamespace(fetch_instagram_insights=fetch)
            async with factory() as session:
                old_data = {**input_row(), "date": old, "total_followers": 123,
                            "new_followers": 4, "unfollowers": 2}
                await upsert_instagram_insights_rows(session, build_instagram_insights_rows(pd.DataFrame([old_data]), old))
                await upsert_instagram_media_insights_rows(session, build_instagram_media_insights_rows(
                    pd.DataFrame([{**input_row(), "date": old, "likes": 5, "comments": 4, "shares": 3, "saves": 2}]), old))
                await session.commit()
                assert await pipeline.instagram_insights(session, old, latest, "manual") == "Data is being updated!"
                rows = (await session.scalars(select(InstagramInsights).order_by(InstagramInsights.date))).all()
                assert [(row.date, row.total_followers) for row in rows] == [(old, 123), (latest, 200)]
                assert fetch.await_args.kwargs["cached_follow_activity"][old] == {"followers": 4, "unfollowers": 2}
                assert fetch.await_args.kwargs["cached_media_totals"][old] == {
                    "likes": 5, "comments": 4, "shares": 3, "saves": 2}
        finally:
            await engine.dispose()

    asyncio.run(scenario())
