"""Characterize first-subscription ETL using synthetic sheets and temporary SQLite."""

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
from app.db.models.external_api import FirstSubs, StgAdsRaw
from app.etl.pipeline_core import DateWindowPipelineRunner
from app.etl.pipelines import GoogleSheetApi
from app.etl.transform import FIRST_SUBS_COLUMNS, normalize_columns


@pytest.fixture
def sheet_rows():
    headers = list(FIRST_SUBS_COLUMNS)
    return [headers, ["2026-11-01", 2, 1, 100, 1, 60, 0, 40]]


async def make_pipeline_and_database(tmp_path, rows):
    engine = create_async_engine(f"sqlite+aiosqlite:///{tmp_path / 'first_subs.db'}")
    async with engine.begin() as connection:
        await connection.run_sync(SqliteBase.metadata.create_all)
    pipeline = GoogleSheetApi.__new__(GoogleSheetApi)
    DateWindowPipelineRunner.__init__(pipeline)
    pipeline.extractor = SimpleNamespace(
        first_subs_sheet_range="synthetic-range",
        fetch_first_subs_rows=AsyncMock(return_value=rows),
    )
    return engine, async_sessionmaker(engine, expire_on_commit=False), pipeline


def test_first_subs_replaces_only_window_and_stages_source(tmp_path, sheet_rows):
    async def scenario():
        engine, factory, pipeline = await make_pipeline_and_database(tmp_path, sheet_rows)
        try:
            async with factory() as session:
                pipeline.extractor.fetch_first_subs_rows.return_value = [
                    sheet_rows[0], ["2026-11-02", 9, 1, 100, 1, 60, 0, 40]]
                await pipeline.first_subs(session, date(2026, 11, 2), date(2026, 11, 2), "manual")
                pipeline.extractor.fetch_first_subs_rows.return_value = sheet_rows
                for _ in range(2):
                    message = await pipeline.first_subs(
                        session, date(2026, 11, 1), date(2026, 11, 1), "manual", "baseline")
                    assert message == "Data is being updated!"
                rows = (await session.scalars(select(FirstSubs).order_by(FirstSubs.date))).all()
                assert [(row.date, row.register_qty) for row in rows] == [
                    (date(2026, 11, 1), 2), (date(2026, 11, 2), 9)]
                assert rows[0].first_subscription_amount == 100
                staged = (await session.scalars(select(StgAdsRaw).where(
                    StgAdsRaw.run_id == "baseline"))).all()
                assert len(staged) == 2
                assert all(row.source == "first_subs" and row.range_name == "synthetic-range" for row in staged)
                assert staged[0].payload == dict(zip(normalize_columns(sheet_rows[0]), sheet_rows[1], strict=True))
        finally:
            await engine.dispose()

    asyncio.run(scenario())


def test_first_subs_invalid_and_empty_input_behavior(tmp_path, sheet_rows):
    async def scenario():
        engine, factory, pipeline = await make_pipeline_and_database(tmp_path, sheet_rows)
        try:
            async with factory() as session:
                await pipeline.first_subs(session, date(2026, 11, 1), date(2026, 11, 1), "manual")
                pipeline.extractor.fetch_first_subs_rows.return_value = [sheet_rows[0], sheet_rows[1], sheet_rows[1]]
                with pytest.raises(HTTPException) as error:
                    await pipeline.first_subs(session, date(2026, 11, 1), date(2026, 11, 1), "manual", "duplicate")
                assert error.value.status_code == 422
                assert error.value.detail == "DQ failed: First Subs contains duplicate dates."
                assert len((await session.scalars(select(StgAdsRaw).where(StgAdsRaw.run_id == "duplicate"))).all()) == 2
                assert len((await session.scalars(select(FirstSubs))).all()) == 1
                pipeline.extractor.fetch_first_subs_rows.return_value = [sheet_rows[0]]
                message = await pipeline.first_subs(session, date(2026, 11, 1), date(2026, 11, 1), "manual")
                assert message == "No data found from source."
                assert (await session.scalars(select(FirstSubs))).all() == []
        finally:
            await engine.dispose()

    asyncio.run(scenario())


def test_first_subs_load_failure_rolls_back_target_but_keeps_staging(tmp_path, sheet_rows, monkeypatch):
    from app.etl import first_subs

    async def scenario():
        engine, factory, pipeline = await make_pipeline_and_database(tmp_path, sheet_rows)
        try:
            async with factory() as session:
                await pipeline.first_subs(session, date(2026, 11, 1), date(2026, 11, 1), "manual")
                async def fail_load(_session, _rows):
                    async with factory() as observer:
                        assert len((await observer.scalars(select(StgAdsRaw).where(
                            StgAdsRaw.run_id == "failed"))).all()) == 1
                    raise RuntimeError("synthetic load failure")

                monkeypatch.setattr(first_subs, "upsert_first_subs_rows", fail_load)
                with pytest.raises(HTTPException) as error:
                    await pipeline.first_subs(session, date(2026, 11, 1), date(2026, 11, 1), "manual", "failed")
                assert error.value.status_code == 500
                assert error.value.detail == "First Subs error: synthetic load failure"
            async with factory() as observer:
                assert (await observer.scalar(select(FirstSubs.register_qty))) == 2
                assert len((await observer.scalars(select(StgAdsRaw).where(StgAdsRaw.run_id == "failed"))).all()) == 1
        finally:
            await engine.dispose()

    asyncio.run(scenario())
