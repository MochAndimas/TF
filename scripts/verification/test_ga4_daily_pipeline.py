"""Characterize GA4 daily ETL with synthetic provider rows and SQLite."""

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
from app.db.models.external_api import Ga4DailyMetrics, StgAdsRaw
from app.etl.pipeline_core import DateWindowPipelineRunner
from app.etl.pipelines import GoogleSheetApi


ROWS = [{"date": "20261101", "platform": "WEB", "daily_active_users": "3",
         "monthly_active_users": "7", "active_users": "5"},
        {"date": "20261101", "platform": "WEB", "daily_active_users": "2",
         "monthly_active_users": "4", "active_users": "1"},
        {"date": "20261101", "platform": "ANDROID", "daily_active_users": "8",
         "monthly_active_users": "10", "active_users": "9"}]


def test_ga4_daily_aggregates_stages_and_replaces_empty(tmp_path):
    async def scenario():
        engine = create_async_engine(f"sqlite+aiosqlite:///{(tmp_path / 'ga4.db').as_posix()}")
        try:
            async with engine.begin() as connection:
                await connection.run_sync(SqliteBase.metadata.create_all)
            factory = async_sessionmaker(engine, expire_on_commit=False)
            pipeline = GoogleSheetApi.__new__(GoogleSheetApi)
            DateWindowPipelineRunner.__init__(pipeline)
            fetch = AsyncMock(return_value=ROWS)
            pipeline.extractor = SimpleNamespace(fetch_ga4_daily_metrics=fetch)
            day = date(2026, 11, 1)
            async with factory() as session:
                for _ in range(2):
                    assert await pipeline.ga4_daily_metrics(session, day, day, "manual", "baseline") == "Data is being updated!"
                result = (await session.scalars(select(Ga4DailyMetrics).order_by(Ga4DailyMetrics.source))).all()
                assert [(row.source, row.daily_active_users, row.active_users) for row in result] == [
                    ("app", 8, 9), ("web", 5, 6)]
                staged = (await session.scalars(select(StgAdsRaw).where(StgAdsRaw.run_id == "baseline"))).all()
                assert len(staged) == 6 and all(row.source == "ga4_daily_metrics" for row in staged)
                fetch.assert_awaited_with(start_date=day, end_date=day)
                fetch.return_value = []
                assert await pipeline.ga4_daily_metrics(session, day, day, "manual") == "No data found from source."
                assert (await session.scalars(select(Ga4DailyMetrics))).all() == []
        finally:
            await engine.dispose()

    asyncio.run(scenario())


def test_ga4_daily_failed_load_restores_target_and_keeps_staging(tmp_path, monkeypatch):
    from app.etl.ga4 import daily_pipeline

    async def scenario():
        engine = create_async_engine(f"sqlite+aiosqlite:///{(tmp_path / 'rollback.db').as_posix()}")
        try:
            async with engine.begin() as connection:
                await connection.run_sync(SqliteBase.metadata.create_all)
            factory = async_sessionmaker(engine, expire_on_commit=False)
            pipeline = GoogleSheetApi.__new__(GoogleSheetApi)
            DateWindowPipelineRunner.__init__(pipeline)
            pipeline.extractor = SimpleNamespace(fetch_ga4_daily_metrics=AsyncMock(return_value=ROWS))
            day = date(2026, 11, 1)
            async with factory() as session:
                await pipeline.ga4_daily_metrics(session, day, day, "manual")

                async def fail_load(_session, _rows):
                    raise RuntimeError("synthetic failure")

                monkeypatch.setattr(daily_pipeline, "upsert_ga4_rows", fail_load)
                with pytest.raises(HTTPException) as error:
                    await pipeline.ga4_daily_metrics(session, day, day, "manual", "failure")
                assert error.value.status_code == 500 and "synthetic failure" in error.value.detail
            async with factory() as observer:
                assert len((await observer.scalars(select(Ga4DailyMetrics))).all()) == 2
                assert len((await observer.scalars(select(StgAdsRaw).where(StgAdsRaw.run_id == "failure"))).all()) == 3
        finally:
            await engine.dispose()

    asyncio.run(scenario())
