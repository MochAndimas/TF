"""Check app first-deposit job lifecycle using an isolated SQLite database."""

import asyncio
from datetime import date
from types import SimpleNamespace
from unittest.mock import Mock

from sqlalchemy import select
from sqlalchemy.ext.asyncio import async_sessionmaker, create_async_engine

import app.db.models  # noqa: F401
from app.db.base import SqliteBase
from app.db.models.etl_run import EtlRun
from app.db.models.external_api import DataDepo, StgAdsRaw
from app.etl import app_first_deposit, job_runner
from app.etl.pipeline_core import DateWindowPipelineRunner
from app.etl.pipelines import GoogleSheetApi
from app.utils.etl_run_utils import start_run


def test_app_first_deposit_job_statuses_and_rollback(tmp_path, monkeypatch):
    async def scenario():
        engine = create_async_engine(f"sqlite+aiosqlite:///{(tmp_path / 'lifecycle.db').as_posix()}")
        try:
            async with engine.begin() as connection:
                await connection.run_sync(SqliteBase.metadata.create_all)
            factory = async_sessionmaker(engine, expire_on_commit=False)
            monkeypatch.setattr(job_runner, "sqlite_async_session", factory)
            clear_cache = Mock()
            monkeypatch.setattr(job_runner, "clear_campaign_analytics_cache", clear_cache)
            pipeline = GoogleSheetApi.__new__(GoogleSheetApi)
            DateWindowPipelineRunner.__init__(pipeline)
            monkeypatch.setattr(job_runner, "GoogleSheetApi", lambda: pipeline)
            state = {"rows": [], "run_id": None}
            day = date(2026, 11, 1)

            async def fetch_rows():
                async with factory() as observer:
                    run = await observer.scalar(select(EtlRun).where(EtlRun.run_id == state["run_id"]))
                    assert run.status == "running" and run.message == "ETL run is in progress."
                if isinstance(state["rows"], Exception):
                    raise state["rows"]
                return state["rows"]

            pipeline.extractor = SimpleNamespace(fetch_app_first_deposit_records=fetch_rows)

            async def run_job(rows):
                state["rows"] = rows
                async with factory() as session:
                    state["run_id"] = await start_run(
                        session, source="app_first_deposit", mode="manual",
                        window_start=day, window_end=day, triggered_by="synthetic",
                    )
                    queued = await session.scalar(select(EtlRun).where(EtlRun.run_id == state["run_id"]))
                    assert queued.status == "queued"
                result = await job_runner.execute_update_job(
                    run_id=state["run_id"], data="app_first_deposit", types="manual",
                    start_date=day, end_date=day,
                )
                async with factory() as observer:
                    run = await observer.scalar(select(EtlRun).where(EtlRun.run_id == state["run_id"]))
                    assert run.ended_at is not None and run.duration_ms is not None
                    return result, run

            row = {"id": "10", "email": "test@example.invalid", "tgl_regis": "2026-11-01",
                   "campaign_id": "123", "Status\nNew / Existing": "New",
                   "First Depo $": "25", "source_name": "google"}
            result, run = await run_job([row])
            assert result["success"] and result["message"] == "Data is being updated!"
            assert run.status == "success" and run.rows_loaded == 1 and run.error_detail is None

            result, run = await run_job(RuntimeError("synthetic source unavailable"))
            assert not result["success"] and run.status == "failed"
            assert run.error_detail == "App first deposit error: synthetic source unavailable"
            async with factory() as observer:
                assert await observer.scalar(select(DataDepo.first_depo)) == 25
                assert (await observer.scalars(
                    select(StgAdsRaw).where(StgAdsRaw.run_id == run.run_id)
                )).all() == []

            result, run = await run_job([{"id": "1"}])
            assert not result["success"] and run.status == "failed"
            assert run.error_detail == "Missing app first deposit columns: ['campaign_id', 'source_name']"
            async with factory() as observer:
                assert await observer.scalar(select(DataDepo.first_depo)) == 25
                assert len((await observer.scalars(select(StgAdsRaw).where(StgAdsRaw.run_id == run.run_id))).all()) == 1

            async def fail_load(_session, _rows):
                raise RuntimeError("synthetic load failure")

            original_load = app_first_deposit.upsert_first_deposit_rows
            monkeypatch.setattr(app_first_deposit, "upsert_first_deposit_rows", fail_load)
            result, run = await run_job([{**row, "First Depo $": "99"}])
            assert not result["success"] and run.status == "failed"
            assert run.error_detail == "App first deposit error: synthetic load failure"
            async with factory() as observer:
                assert await observer.scalar(select(DataDepo.first_depo)) == 25
                assert len((await observer.scalars(select(StgAdsRaw).where(StgAdsRaw.run_id == run.run_id))).all()) == 1

            # Empty loads still execute the load callback, so restore the real one.
            monkeypatch.setattr(app_first_deposit, "upsert_first_deposit_rows", original_load)
            result, run = await run_job([])
            assert result["success"] and result["message"] == "No data found from source."
            assert run.status == "success" and run.rows_loaded == 0
            async with factory() as observer:
                assert (await observer.scalars(select(DataDepo))).all() == []
            assert clear_cache.call_count == 2
        finally:
            await engine.dispose()

    asyncio.run(scenario())
