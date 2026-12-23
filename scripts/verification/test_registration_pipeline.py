"""Characterize registration ETL with synthetic sheets and temporary SQLite."""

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
from app.db.models.external_api import DailyRegister, RegisUtmDaily, StgAdsRaw
from app.etl.pipeline_core import DateWindowPipelineRunner
from app.etl.pipelines import GoogleSheetApi


CASES = [
    ("daily_register", DailyRegister, "fetch_daily_register_rows", "daily_regis_sheet_range",
     [["tgl_regis", "campaignid", "id", "tag"], ["2026-11-01", "C1", "1", "CP1"]]),
    ("regis_utm_daily", RegisUtmDaily, "fetch_regis_utm_daily_rows", "regis_utm_sheet_range",
     [["Sources", "01-Nov-2026"], ["Google", "3"]]),
]


@pytest.mark.parametrize("source,model,fetch_name,range_name,raw", CASES)
def test_registration_staging_idempotency_empty(tmp_path, source, model, fetch_name, range_name, raw):
    async def scenario():
        engine = create_async_engine(f"sqlite+aiosqlite:///{(tmp_path / 'test.db').as_posix()}")
        try:
            async with engine.begin() as connection:
                await connection.run_sync(SqliteBase.metadata.create_all)
            factory = async_sessionmaker(engine, expire_on_commit=False)
            pipeline = GoogleSheetApi.__new__(GoogleSheetApi)
            DateWindowPipelineRunner.__init__(pipeline)
            fetch = AsyncMock(return_value=raw)
            pipeline.extractor = SimpleNamespace(**{fetch_name: fetch, range_name: "synthetic"})
            async with factory() as session:
                day = date(2026, 11, 1)
                run = getattr(pipeline, source)
                for _ in range(2):
                    assert await run(session, day, day, "manual", "baseline") == "Data is being updated!"
                assert len((await session.scalars(select(model))).all()) == 1
                staged = (await session.scalars(select(StgAdsRaw).where(StgAdsRaw.run_id == "baseline"))).all()
                assert len(staged) == 2 and all(row.source == source and row.range_name == "synthetic" for row in staged)
                fetch.return_value = []
                assert await run(session, day, day, "manual") == "No data found from source."
                assert (await session.scalars(select(model))).all() == []
        finally:
            await engine.dispose()

    asyncio.run(scenario())


@pytest.mark.parametrize("source,model,fetch_name,range_name,raw", CASES)
def test_registration_failed_load_restores_target_and_keeps_staging(
    tmp_path, monkeypatch, source, model, fetch_name, range_name, raw,
):
    from app.etl import registration_pipeline

    async def scenario():
        engine = create_async_engine(f"sqlite+aiosqlite:///{(tmp_path / 'rollback.db').as_posix()}")
        try:
            async with engine.begin() as connection:
                await connection.run_sync(SqliteBase.metadata.create_all)
            factory = async_sessionmaker(engine, expire_on_commit=False)
            pipeline = GoogleSheetApi.__new__(GoogleSheetApi)
            DateWindowPipelineRunner.__init__(pipeline)
            pipeline.extractor = SimpleNamespace(**{fetch_name: AsyncMock(return_value=raw), range_name: "synthetic"})
            async with factory() as session:
                day = date(2026, 11, 1)
                run = getattr(pipeline, source)
                await run(session, day, day, "manual")

                async def fail_load(_session, _rows):
                    raise RuntimeError("synthetic failure")

                monkeypatch.setattr(registration_pipeline, f"upsert_{source}_rows", fail_load)
                with pytest.raises(HTTPException) as error:
                    await run(session, day, day, "manual", "failure")
                assert error.value.status_code == 500 and "synthetic failure" in error.value.detail
            async with factory() as observer:
                assert len((await observer.scalars(select(model))).all()) == 1
                assert len((await observer.scalars(select(StgAdsRaw).where(StgAdsRaw.run_id == "failure"))).all()) == 1
        finally:
            await engine.dispose()

    asyncio.run(scenario())


@pytest.mark.parametrize("source,model,fetch_name,range_name,raw", CASES)
def test_registration_source_failure_preserves_existing_data(
    tmp_path, source, model, fetch_name, range_name, raw,
):
    async def scenario():
        engine = create_async_engine(f"sqlite+aiosqlite:///{(tmp_path / 'source_failure.db').as_posix()}")
        try:
            async with engine.begin() as connection:
                await connection.run_sync(SqliteBase.metadata.create_all)
            factory = async_sessionmaker(engine, expire_on_commit=False)
            pipeline = GoogleSheetApi.__new__(GoogleSheetApi)
            DateWindowPipelineRunner.__init__(pipeline)
            fetch = AsyncMock(return_value=raw)
            pipeline.extractor = SimpleNamespace(**{fetch_name: fetch, range_name: "synthetic"})
            day = date(2026, 11, 1)
            async with factory() as session:
                run = getattr(pipeline, source)
                await run(session, day, day, "manual", "initial")
                fetch.side_effect = RuntimeError("synthetic source failure")
                with pytest.raises(HTTPException) as error:
                    await run(session, day, day, "manual", "failed-source")
                assert error.value.status_code == 500
                assert "synthetic source failure" in error.value.detail
            async with factory() as observer:
                assert len((await observer.scalars(select(model))).all()) == 1
                assert (await observer.scalars(
                    select(StgAdsRaw).where(StgAdsRaw.run_id == "failed-source")
                )).all() == []
        finally:
            await engine.dispose()

    asyncio.run(scenario())
