"""Characterize deposit source pipelines using synthetic input and SQLite."""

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
from app.db.models.external_api import DataDepo, DataDepoBa, DataMsDeposit, StgAdsRaw
from app.etl.pipeline_core import DateWindowPipelineRunner
from app.etl.pipelines import GoogleSheetApi


BASE = {"id": "1", "email": "test@example.com", "tgl_regis": "2026-11-01", "campaignid": "C1",
        "Status\nNew / Existing": "New", "First Depo $": "25"}
CASES = [
    ("first_deposit", DataDepo, "fetch_first_deposit_records", [{**BASE, "tag": "CP1"}]),
    ("first_deposit_ba", DataDepoBa, "fetch_first_deposit_records", [{**BASE, "tag": "NUBAAON1"}]),
    ("ms_deposit", DataMsDeposit, "fetch_ms_deposit_records", [{**BASE, "tag": "MS1", "Time To Closing": "1",
      "Last Depo": "2026-11-01", "Last Depo Amount": "20", "Last Activity": "2026-11-01"}]),
]


@pytest.mark.parametrize("source,model,fetch_name,raw", CASES)
def test_deposit_source_staging_idempotency_empty(tmp_path, source, model, fetch_name, raw):
    async def scenario():
        engine = create_async_engine(f"sqlite+aiosqlite:///{(tmp_path / 'test.db').as_posix()}")
        try:
            async with engine.begin() as conn:
                await conn.run_sync(SqliteBase.metadata.create_all)
            factory = async_sessionmaker(engine, expire_on_commit=False)
            pipeline = GoogleSheetApi.__new__(GoogleSheetApi)
            DateWindowPipelineRunner.__init__(pipeline)
            fetch = AsyncMock(return_value=raw)
            pipeline.extractor = SimpleNamespace(**{fetch_name: fetch})
            async with factory() as session:
                day = date(2026, 11, 1)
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


@pytest.mark.parametrize("source,model,fetch_name,raw", CASES)
def test_deposit_source_failed_load_restores_window(tmp_path, monkeypatch, source, model, fetch_name, raw):
    from app.etl import deposit_source_pipeline

    async def scenario():
        engine = create_async_engine(f"sqlite+aiosqlite:///{(tmp_path / 'rollback.db').as_posix()}")
        try:
            async with engine.begin() as conn:
                await conn.run_sync(SqliteBase.metadata.create_all)
            factory = async_sessionmaker(engine, expire_on_commit=False)
            pipeline = GoogleSheetApi.__new__(GoogleSheetApi)
            DateWindowPipelineRunner.__init__(pipeline)
            pipeline.extractor = SimpleNamespace(**{fetch_name: AsyncMock(return_value=raw)})
            async with factory() as session:
                day = date(2026, 11, 1)
                run = getattr(pipeline, source)
                await run(session, day, day, "manual")

                async def fail_load(_session, _rows):
                    raise RuntimeError("synthetic failure")

                monkeypatch.setattr(deposit_source_pipeline, f"upsert_{source}_rows", fail_load)
                with pytest.raises(HTTPException) as error:
                    await run(session, day, day, "manual", "failure")
                assert error.value.status_code == 500 and "synthetic failure" in error.value.detail
            async with factory() as observer:
                assert len((await observer.scalars(select(model))).all()) == 1
                assert len((await observer.scalars(select(StgAdsRaw).where(StgAdsRaw.run_id == "failure"))).all()) == 1
        finally:
            await engine.dispose()

    asyncio.run(scenario())
