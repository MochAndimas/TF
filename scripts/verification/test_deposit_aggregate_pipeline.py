"""Characterize deposit aggregate pipelines using synthetic sheets and SQLite."""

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
from app.db.models.external_api import AllDepo, FirstDepo, StgAdsRaw
from app.etl.pipeline_core import DateWindowPipelineRunner
from app.etl.pipelines import GoogleSheetApi
from app.etl.load import build_all_depo_rows, build_first_depo_rows
from app.etl.transform import ALL_DEPO_COLUMNS, FIRST_DEPO_COLUMNS


@pytest.mark.parametrize("builder", [build_all_depo_rows, build_first_depo_rows])
def test_deposit_builders_preserve_values_and_numeric_conversions(builder):
    pull_date = date(2026, 11, 2)
    frame = pd.DataFrame([{"date": date(2026, 11, 1), "total_qty": 3.9,
                           "total_amount": "4.5", "other": "unchanged"}])
    assert builder(frame, pull_date) == [{"date": date(2026, 11, 1), "total_qty": 3,
                                          "total_amount": 4.5, "other": "unchanged",
                                          "pull_date": pull_date}]
    assert frame.loc[0, "total_qty"] == 3.9
    assert builder(frame.iloc[:0], pull_date) == []


@pytest.mark.parametrize("source,model,columns,label", [
    ("all_depo", AllDepo, ALL_DEPO_COLUMNS, "All Depo"),
    ("first_depo", FirstDepo, FIRST_DEPO_COLUMNS, "First Depo"),
])
def test_deposit_pipeline_window_duplicate_empty_and_staging(tmp_path, source, model, columns, label):
    async def scenario():
        engine = create_async_engine(f"sqlite+aiosqlite:///{(tmp_path / 'test.db').as_posix()}")
        try:
            async with engine.begin() as conn:
                await conn.run_sync(SqliteBase.metadata.create_all)
            factory = async_sessionmaker(engine, expire_on_commit=False)
            pipeline = GoogleSheetApi.__new__(GoogleSheetApi)
            DateWindowPipelineRunner.__init__(pipeline)
            headers = list(columns)
            row = ["2026-11-01", *(["2"] * (len(headers) - 1))]
            fetch = AsyncMock(return_value=[headers, row])
            pipeline.extractor = SimpleNamespace(**{f"fetch_{source}_rows": fetch,
                                                      f"{source}_sheet_range": "synthetic"})
            async with factory() as session:
                runner = getattr(pipeline, source)
                day = date(2026, 11, 1)
                assert await runner(session, day, day, "manual", "ok") == "Data is being updated!"
                assert len((await session.scalars(select(model))).all()) == 1
                staged = (await session.scalars(select(StgAdsRaw).where(StgAdsRaw.run_id == "ok"))).all()
                assert len(staged) == 1 and staged[0].source == source and staged[0].range_name == "synthetic"
                fetch.return_value = [headers, row, row]
                with pytest.raises(HTTPException) as error:
                    await runner(session, day, day, "manual", "duplicate")
                assert error.value.status_code == 422
                assert error.value.detail == f"DQ failed: {label} contains duplicate dates."
                assert len((await session.scalars(select(model))).all()) == 1
                fetch.return_value = [headers]
                assert await runner(session, day, day, "manual") == "No data found from source."
                assert (await session.scalars(select(model))).all() == []
        finally:
            await engine.dispose()

    asyncio.run(scenario())


@pytest.mark.parametrize("source,model,columns,label", [
    ("all_depo", AllDepo, ALL_DEPO_COLUMNS, "All Depo"),
    ("first_depo", FirstDepo, FIRST_DEPO_COLUMNS, "First Depo"),
])
def test_deposit_pipeline_failed_load_keeps_previous_window(tmp_path, monkeypatch, source, model, columns, label):
    from app.etl import deposit_aggregate_pipeline

    async def scenario():
        engine = create_async_engine(f"sqlite+aiosqlite:///{(tmp_path / 'rollback.db').as_posix()}")
        try:
            async with engine.begin() as conn:
                await conn.run_sync(SqliteBase.metadata.create_all)
            factory = async_sessionmaker(engine, expire_on_commit=False)
            pipeline = GoogleSheetApi.__new__(GoogleSheetApi)
            DateWindowPipelineRunner.__init__(pipeline)
            headers = list(columns)
            fetch = AsyncMock(return_value=[headers, ["2026-11-01", *(["2"] * (len(headers) - 1))]])
            pipeline.extractor = SimpleNamespace(**{f"fetch_{source}_rows": fetch,
                                                      f"{source}_sheet_range": "synthetic"})
            day = date(2026, 11, 1)
            async with factory() as session:
                runner = getattr(pipeline, source)
                await runner(session, day, day, "manual")

                async def fail_load(_session, _rows):
                    async with factory() as observer:
                        assert len((await observer.scalars(select(StgAdsRaw).where(
                            StgAdsRaw.run_id == "failure"))).all()) == 1
                    raise RuntimeError("synthetic load failure")

                monkeypatch.setattr(deposit_aggregate_pipeline, f"upsert_{source}_rows", fail_load)
                with pytest.raises(HTTPException) as error:
                    await runner(session, day, day, "manual", "failure")
                assert error.value.status_code == 500
                assert error.value.detail == f"{label} error: synthetic load failure"
            async with factory() as observer:
                assert len((await observer.scalars(select(model))).all()) == 1
                assert len((await observer.scalars(select(StgAdsRaw).where(
                    StgAdsRaw.run_id == "failure"))).all()) == 1
        finally:
            await engine.dispose()

    asyncio.run(scenario())
