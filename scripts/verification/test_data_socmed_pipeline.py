"""Verify Data Socmed ETL transactions against an isolated database."""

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
from app.db.models.external_api import DataSocmed, StgAdsRaw
from app.etl import pipelines
from app.etl.pipeline_core import DateWindowPipelineRunner


def test_data_socmed_empty_failure_and_rollback(tmp_path, monkeypatch):
    async def scenario():
        engine = create_async_engine(f"sqlite+aiosqlite:///{(tmp_path / 'social.db').as_posix()}")
        try:
            async with engine.begin() as connection:
                await connection.run_sync(SqliteBase.metadata.create_all)
            factory = async_sessionmaker(engine, expire_on_commit=False)
            pipeline = pipelines.GoogleSheetApi.__new__(pipelines.GoogleSheetApi)
            DateWindowPipelineRunner.__init__(pipeline)
            row = {"tgl_regis": "2026-11-01", "id": "1", "fullname": "Test",
                   "utm_source": "instagram", "utm_medium": "social", "tag": "test",
                   "user_status": "New", "first_depo": "25", "time_to_closing": "1",
                   "first_depo_date": "2026-11-01"}
            fetch = AsyncMock(return_value=[row])
            pipeline.extractor = SimpleNamespace(fetch_data_socmed_rows=fetch, data_socmed_sheet_range="synthetic")
            day, other = date(2026, 11, 1), date(2026, 11, 2)
            async with factory() as session:
                assert await pipeline.data_socmed(session, day, day, "manual", "initial") == "Data is being updated!"
                fetch.side_effect = RuntimeError("source unavailable")
                with pytest.raises(HTTPException) as error:
                    await pipeline.data_socmed(session, day, day, "manual", "failed-source")
                assert error.value.status_code == 500
                assert len((await session.scalars(select(DataSocmed))).all()) == 1
                assert (await session.scalars(select(StgAdsRaw).where(StgAdsRaw.run_id == "failed-source"))).all() == []
                fetch.side_effect = None

                async def fail_load(_session, _rows):
                    raise RuntimeError("load failure")

                with monkeypatch.context() as patch:
                    patch.setattr(pipelines, "upsert_data_socmed_rows", fail_load)
                    with pytest.raises(HTTPException) as error:
                        await pipeline.data_socmed(session, day, day, "manual", "failed-load")
                    assert error.value.status_code == 500
                assert len((await session.scalars(select(DataSocmed))).all()) == 1
                assert len((await session.scalars(select(StgAdsRaw).where(StgAdsRaw.run_id == "failed-load"))).all()) == 1
                fetch.return_value = [{**row, "tgl_regis": other.isoformat()}]
                assert await pipeline.data_socmed(session, other, other, "manual") == "Data is being updated!"
                assert await pipeline.data_socmed(session, day, day, "manual") == "No data found for selected date range."
                assert (await session.scalars(select(DataSocmed.tgl_regis))).all() == [other]
                fetch.return_value = []
                assert await pipeline.data_socmed(session, other, other, "manual") == "No data found from source."
                assert (await session.scalars(select(DataSocmed))).all() == []
        finally:
            await engine.dispose()

    asyncio.run(scenario())
