"""Characterize campaign ads ETL using synthetic provider rows and SQLite."""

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
from app.db.models.external_api import FacebookAds, GoogleAds, StgAdsRaw, TikTokAds
from app.etl.pipeline_core import DateWindowPipelineRunner
from app.etl.pipelines import GoogleSheetApi


ROW = {"date": "2026-11-01", "campaign_id": "C1", "campaign_name": "Campaign",
       "ad_group": "Group", "ad_name": "Ad", "cost": 10, "impressions": 100, "clicks": 5, "leads": 1}
HEADERS = list(ROW)
CASES = [
    (GoogleAds, "fetch_google_ads_metrics", [ROW, {**ROW, "cost": 20}], "google_ads_api"),
    (FacebookAds, "fetch_facebook_ads_metrics", [ROW, {**ROW, "cost": 20}], "meta_ads_api"),
    (TikTokAds, "fetch_sheet_values", [HEADERS, list(ROW.values()), list({**ROW, "cost": 20}.values())], "synthetic"),
]


@pytest.mark.parametrize("model,fetch_name,raw,expected_range", CASES)
def test_ads_pipeline_routes_dedupes_stages_and_handles_empty(tmp_path, model, fetch_name, raw, expected_range):
    async def scenario():
        engine = create_async_engine(f"sqlite+aiosqlite:///{(tmp_path / 'ads.db').as_posix()}")
        try:
            async with engine.begin() as connection:
                await connection.run_sync(SqliteBase.metadata.create_all)
            factory = async_sessionmaker(engine, expire_on_commit=False)
            pipeline = GoogleSheetApi.__new__(GoogleSheetApi)
            DateWindowPipelineRunner.__init__(pipeline)
            fetch = AsyncMock(return_value=raw)
            pipeline.extractor = SimpleNamespace(**{fetch_name: fetch})
            day = date(2026, 11, 1)
            async with factory() as session:
                for _ in range(2):
                    assert await pipeline.campaign_ads("synthetic", session, model, day, day, "manual", "baseline") == "Data is being updated!"
                rows = (await session.scalars(select(model))).all()
                assert len(rows) == 1 and rows[0].cost == 20
                staged = (await session.scalars(select(StgAdsRaw).where(StgAdsRaw.run_id == "baseline"))).all()
                assert len(staged) == 4
                assert all(row.source == model.__tablename__ and row.range_name == expected_range for row in staged)
                if fetch_name == "fetch_sheet_values":
                    fetch.assert_awaited_with("synthetic")
                else:
                    fetch.assert_awaited_with(start_date=day, end_date=day)
                fetch.return_value = []
                assert await pipeline.campaign_ads("synthetic", session, model, day, day, "manual") == "No data found from source."
                assert (await session.scalars(select(model))).all() == []
        finally:
            await engine.dispose()

    asyncio.run(scenario())


@pytest.mark.parametrize("model,fetch_name,raw,expected_range", CASES)
def test_ads_failed_load_restores_target_and_keeps_staging(tmp_path, monkeypatch, model, fetch_name, raw, expected_range):
    from app.etl import campaign_ads_pipeline

    async def scenario():
        engine = create_async_engine(f"sqlite+aiosqlite:///{(tmp_path / 'rollback.db').as_posix()}")
        try:
            async with engine.begin() as connection:
                await connection.run_sync(SqliteBase.metadata.create_all)
            factory = async_sessionmaker(engine, expire_on_commit=False)
            pipeline = GoogleSheetApi.__new__(GoogleSheetApi)
            DateWindowPipelineRunner.__init__(pipeline)
            pipeline.extractor = SimpleNamespace(**{fetch_name: AsyncMock(return_value=raw)})
            day = date(2026, 11, 1)
            async with factory() as session:
                await pipeline.campaign_ads("synthetic", session, model, day, day, "manual")

                async def fail_load(**_kwargs):
                    raise RuntimeError("synthetic failure")

                monkeypatch.setattr(campaign_ads_pipeline, "upsert_ads_rows", fail_load)
                with pytest.raises(HTTPException) as error:
                    await pipeline.campaign_ads("synthetic", session, model, day, day, "manual", "failure")
                assert error.value.status_code == 500 and "synthetic failure" in error.value.detail
            async with factory() as observer:
                rows = (await observer.scalars(select(model))).all()
                assert len(rows) == 1 and rows[0].cost == 20
                staged = (await observer.scalars(select(StgAdsRaw).where(StgAdsRaw.run_id == "failure"))).all()
                assert len(staged) == 2 and all(row.range_name == expected_range for row in staged)
        finally:
            await engine.dispose()

    asyncio.run(scenario())
