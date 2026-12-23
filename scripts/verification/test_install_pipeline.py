"""Characterize install pipelines using synthetic provider rows and SQLite."""

import asyncio
from datetime import date, timedelta
from types import SimpleNamespace
from unittest.mock import AsyncMock

import pytest
from fastapi import HTTPException
from sqlalchemy import select
from sqlalchemy.ext.asyncio import async_sessionmaker, create_async_engine

import app.db.models  # noqa: F401
from app.db.base import SqliteBase
from app.db.models.external_api import AppleInstall, PlayConsoleInstallMetrics, StgAdsRaw
from app.etl.pipeline_core import DateWindowPipelineRunner
from app.etl.pipelines import GoogleSheetApi


CASES = [
    ("play_console_install_metrics", PlayConsoleInstallMetrics, "fetch_play_console_install_rows", [
        {"Date": "2026-11-01", "Package": "app", "Country": "ID", "Installers": "3", "Uninstallers": "1"}]),
    ("apple_install", AppleInstall, "fetch_apple_install_rows", [
        {"Date": "2026-11-01", "_apple_report": "downloads", "_apple_processing_date": "2026-11-02",
         "Download Type": "First-time download", "Counts": "3"}]),
]


@pytest.mark.parametrize("source,model,fetch_name,raw", CASES)
def test_install_pipeline_staging_replacement_and_empty(tmp_path, source, model, fetch_name, raw):
    async def scenario():
        engine = create_async_engine(f"sqlite+aiosqlite:///{(tmp_path / 'install.db').as_posix()}")
        try:
            async with engine.begin() as conn:
                await conn.run_sync(SqliteBase.metadata.create_all)
            factory = async_sessionmaker(engine, expire_on_commit=False)
            pipeline = GoogleSheetApi.__new__(GoogleSheetApi)
            DateWindowPipelineRunner.__init__(pipeline)
            fetch = AsyncMock(return_value=raw)
            pipeline.extractor = SimpleNamespace(**{fetch_name: fetch})
            async with factory() as session:
                run = getattr(pipeline, source)
                day = date(2026, 11, 1)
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
def test_install_failed_load_rolls_back_target_but_keeps_staging(tmp_path, monkeypatch, source, model, fetch_name, raw):
    from app.etl import install_pipeline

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

                name = "upsert_apple_install_rows" if source == "apple_install" else "upsert_play_console_install_rows"
                monkeypatch.setattr(install_pipeline, name, fail_load)
                with pytest.raises(HTTPException) as error:
                    await run(session, day, day, "manual", "failure")
                assert error.value.status_code == 500 and "synthetic failure" in error.value.detail
            async with factory() as observer:
                assert len((await observer.scalars(select(model))).all()) == 1
                assert len((await observer.scalars(select(StgAdsRaw).where(StgAdsRaw.run_id == "failure"))).all()) == 1
        finally:
            await engine.dispose()

    asyncio.run(scenario())


@pytest.mark.parametrize("source,model,fetch_name,raw", CASES)
def test_install_source_failure_preserves_existing_data(tmp_path, source, model, fetch_name, raw):
    async def scenario():
        engine = create_async_engine(f"sqlite+aiosqlite:///{(tmp_path / 'source_failure.db').as_posix()}")
        try:
            async with engine.begin() as conn:
                await conn.run_sync(SqliteBase.metadata.create_all)
            factory = async_sessionmaker(engine, expire_on_commit=False)
            pipeline = GoogleSheetApi.__new__(GoogleSheetApi)
            DateWindowPipelineRunner.__init__(pipeline)
            fetch = AsyncMock(return_value=raw)
            pipeline.extractor = SimpleNamespace(**{fetch_name: fetch})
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


@pytest.mark.parametrize("source,model,fetch_name,raw", CASES)
def test_install_no_rows_in_window_preserves_other_dates(tmp_path, source, model, fetch_name, raw):
    async def scenario():
        engine = create_async_engine(f"sqlite+aiosqlite:///{(tmp_path / 'empty_window.db').as_posix()}")
        try:
            async with engine.begin() as conn:
                await conn.run_sync(SqliteBase.metadata.create_all)
            factory = async_sessionmaker(engine, expire_on_commit=False)
            pipeline = GoogleSheetApi.__new__(GoogleSheetApi)
            DateWindowPipelineRunner.__init__(pipeline)
            fetch = AsyncMock(return_value=raw)
            pipeline.extractor = SimpleNamespace(**{fetch_name: fetch})
            day = date(2026, 11, 1)
            following = day + timedelta(days=1)
            async with factory() as session:
                run = getattr(pipeline, source)
                await run(session, day, day, "manual", "initial")
                fetch.return_value = [{**row, "Date": following.isoformat()} for row in raw]
                await run(session, following, following, "manual", "following")
                result = await run(session, day, day, "manual", "no-window-rows")
                assert result == "No data found for selected date range."
            async with factory() as observer:
                assert (await observer.scalars(select(model.date))).all() == [following]
                assert len((await observer.scalars(
                    select(StgAdsRaw).where(StgAdsRaw.run_id == "no-window-rows")
                )).all()) == 1
        finally:
            await engine.dispose()

    asyncio.run(scenario())


def test_apple_snapshot_mode_and_report_request():
    async def scenario():
        pipeline = GoogleSheetApi.__new__(GoogleSheetApi)
        pipeline.extractor = SimpleNamespace(request_apple_analytics_report=AsyncMock(return_value="synthetic"))
        with pytest.raises(ValueError, match="only run in manual mode"):
            await pipeline.apple_install_snapshot(None, types="auto")
        assert await pipeline.apple_report_request(None) == (
            "Apple one-time analytics report request is ready. Request ID: synthetic")
        pipeline.extractor.request_apple_analytics_report.assert_awaited_once_with(access_type="ONE_TIME_SNAPSHOT")

    asyncio.run(scenario())


def test_apple_ongoing_auto_window_and_snapshot_dispatch():
    async def scenario():
        pipeline = GoogleSheetApi.__new__(GoogleSheetApi)
        pipeline._run_date_window_pipeline = AsyncMock(return_value="synthetic")
        assert await pipeline.apple_install(None, types="auto") == "synthetic"
        spec = pipeline._run_date_window_pipeline.await_args.kwargs["spec"]
        assert spec.resolve_window("auto", None, None) == (date.today() - timedelta(days=5),) * 2
        pipeline._run_date_window_pipeline.reset_mock()
        assert await pipeline.apple_install_snapshot(None, date(2026, 11, 1), date(2026, 11, 2)) == "synthetic"
        snapshot = pipeline._run_date_window_pipeline.await_args.kwargs["spec"]
        assert snapshot.source == "apple_install_snapshot" and snapshot.resolve_window is None

    asyncio.run(scenario())
