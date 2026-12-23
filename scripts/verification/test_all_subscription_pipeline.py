"""Characterize all-subscription ETL with synthetic sheets and temporary SQLite."""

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
from app.db.models.external_api import AllSubscription, StgAdsRaw
from app.etl.pipeline_core import DateWindowPipelineRunner
from app.etl.pipelines import GoogleSheetApi
from app.etl.transform import ALL_SUBSCRIPTION_COLUMNS, normalize_columns


@pytest.fixture
def sheet_rows():
    return [list(ALL_SUBSCRIPTION_COLUMNS), ["2026-11-01", 4, 100, 2, 40, 3]]


async def make_pipeline_and_database(tmp_path, rows):
    engine = create_async_engine(f"sqlite+aiosqlite:///{tmp_path / 'all_subscription.db'}")
    async with engine.begin() as connection:
        await connection.run_sync(SqliteBase.metadata.create_all)
    pipeline = GoogleSheetApi.__new__(GoogleSheetApi)
    DateWindowPipelineRunner.__init__(pipeline)
    pipeline.extractor = SimpleNamespace(
        all_subscription_sheet_range="synthetic-range",
        fetch_all_subscription_rows=AsyncMock(return_value=rows),
    )
    return engine, async_sessionmaker(engine, expire_on_commit=False), pipeline


def test_replacement_window_idempotency_and_staging(tmp_path, sheet_rows):
    async def scenario():
        engine, factory, pipeline = await make_pipeline_and_database(tmp_path, sheet_rows)
        try:
            async with factory() as session:
                pipeline.extractor.fetch_all_subscription_rows.return_value = [
                    sheet_rows[0], ["2026-11-02", 9, 200, 3, 50, 8]]
                await pipeline.all_subscription(session, date(2026, 11, 2), date(2026, 11, 2), "manual")
                pipeline.extractor.fetch_all_subscription_rows.return_value = sheet_rows
                for _ in range(2):
                    message = await pipeline.all_subscription(
                        session, date(2026, 11, 1), date(2026, 11, 1), "manual", "baseline")
                    assert message == "Data is being updated!"
                rows = (await session.scalars(select(AllSubscription).order_by(AllSubscription.date))).all()
                assert [(r.date, r.total_subscription_qty, r.unique_subscribers) for r in rows] == [
                    (date(2026, 11, 1), 4, 3), (date(2026, 11, 2), 9, 8)]
                assert rows[0].total_subscription_amount == 100
                staged = (await session.scalars(select(StgAdsRaw).where(StgAdsRaw.run_id == "baseline"))).all()
                assert len(staged) == 2
                assert all(r.source == "all_subscription" and r.range_name == "synthetic-range" for r in staged)
                assert staged[0].payload == dict(zip(normalize_columns(sheet_rows[0]), sheet_rows[1], strict=True))
        finally:
            await engine.dispose()

    asyncio.run(scenario())


def test_duplicate_validation_and_empty_source(tmp_path, sheet_rows):
    async def scenario():
        engine, factory, pipeline = await make_pipeline_and_database(tmp_path, sheet_rows)
        try:
            async with factory() as session:
                await pipeline.all_subscription(session, date(2026, 11, 1), date(2026, 11, 1), "manual")
                pipeline.extractor.fetch_all_subscription_rows.return_value = [sheet_rows[0], sheet_rows[1], sheet_rows[1]]
                with pytest.raises(HTTPException) as error:
                    await pipeline.all_subscription(session, date(2026, 11, 1), date(2026, 11, 1), "manual", "duplicate")
                assert error.value.status_code == 422
                assert error.value.detail == "DQ failed: All Subscription contains duplicate dates."
                assert len((await session.scalars(select(StgAdsRaw).where(StgAdsRaw.run_id == "duplicate"))).all()) == 2
                assert len((await session.scalars(select(AllSubscription))).all()) == 1
                pipeline.extractor.fetch_all_subscription_rows.return_value = [sheet_rows[0]]
                assert await pipeline.all_subscription(
                    session, date(2026, 11, 1), date(2026, 11, 1), "manual") == "No data found from source."
                assert (await session.scalars(select(AllSubscription))).all() == []
        finally:
            await engine.dispose()

    asyncio.run(scenario())


def test_load_failure_rolls_back_target_but_keeps_staging(tmp_path, sheet_rows, monkeypatch):
    from app.etl import all_subscription

    async def scenario():
        engine, factory, pipeline = await make_pipeline_and_database(tmp_path, sheet_rows)
        try:
            async with factory() as session:
                await pipeline.all_subscription(session, date(2026, 11, 1), date(2026, 11, 1), "manual")

                async def fail_load(_session, _rows):
                    async with factory() as observer:
                        assert len((await observer.scalars(select(StgAdsRaw).where(
                            StgAdsRaw.run_id == "failed"))).all()) == 1
                    raise RuntimeError("synthetic load failure")

                monkeypatch.setattr(all_subscription, "upsert_all_subscription_rows", fail_load)
                with pytest.raises(HTTPException) as error:
                    await pipeline.all_subscription(session, date(2026, 11, 1), date(2026, 11, 1), "manual", "failed")
                assert error.value.status_code == 500
                assert error.value.detail == "All Subscription error: synthetic load failure"
            async with factory() as observer:
                assert await observer.scalar(select(AllSubscription.total_subscription_qty)) == 4
                assert len((await observer.scalars(select(StgAdsRaw).where(StgAdsRaw.run_id == "failed"))).all()) == 1
        finally:
            await engine.dispose()

    asyncio.run(scenario())
