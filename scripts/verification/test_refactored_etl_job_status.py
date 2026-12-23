"""Check shared job status handling for refactored ETL source dispatches."""

import asyncio
from datetime import date
from unittest.mock import AsyncMock, Mock

from sqlalchemy import select
from sqlalchemy.ext.asyncio import async_sessionmaker, create_async_engine
from sqlalchemy.pool import StaticPool

import app.db.models  # noqa: F401
from app.db.base import SqliteBase
from app.db.models.etl_run import EtlRun
from app.etl import job_runner
from app.utils.etl_run_utils import start_run
from scripts.verification.test_refactored_etl_source_failures import CASES


def test_refactored_sources_record_empty_success_and_failure(monkeypatch):
    async def scenario():
        engine = create_async_engine("sqlite+aiosqlite:///:memory:", poolclass=StaticPool)
        try:
            async with engine.begin() as connection:
                await connection.run_sync(SqliteBase.metadata.create_all)
            factory = async_sessionmaker(engine, expire_on_commit=False)
            monkeypatch.setattr(job_runner, "sqlite_async_session", factory)
            monkeypatch.setattr(job_runner, "GoogleSheetApi", lambda: None)
            monkeypatch.setattr(job_runner, "count_source_rows", AsyncMock(return_value=0))
            monkeypatch.setattr(job_runner, "clear_campaign_analytics_cache", Mock())
            sources = {model.__tablename__ if model else source for source, _, model in CASES}
            day = date(2026, 11, 1)
            for source in sorted(sources):
                for failed in (False, True):
                    message = "No data found from source."
                    executor = AsyncMock(side_effect=RuntimeError("source unavailable") if failed else None,
                                         return_value=message)
                    monkeypatch.setitem(job_runner.PIPELINE_EXECUTORS, source, executor)
                    async with factory() as session:
                        run_id = await start_run(session, source=source, mode="manual",
                                                 window_start=day, window_end=day,
                                                 triggered_by="synthetic")
                    result = await job_runner.execute_update_job(
                        run_id=run_id, data=source, types="manual", start_date=day, end_date=day,
                    )
                    async with factory() as session:
                        run = await session.scalar(select(EtlRun).where(EtlRun.run_id == run_id))
                        assert run.status == ("failed" if failed else "success"), source
                        assert bool(result["success"]) is not failed
                        assert run.ended_at is not None and run.duration_ms is not None
                        if failed:
                            assert run.error_detail == "source unavailable"
                        else:
                            assert run.message == message and run.rows_loaded == 0
                    executor.assert_awaited_once()
        finally:
            await engine.dispose()

    asyncio.run(scenario())
