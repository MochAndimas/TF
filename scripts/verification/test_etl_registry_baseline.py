"""Preserve source dispatch, scheduling order, model and date-column mappings."""

import json
import asyncio
from datetime import date, datetime
from pathlib import Path
from unittest.mock import Mock

import app.db.models  # noqa: F401
from sqlalchemy import select
from sqlalchemy.ext.asyncio import async_sessionmaker, create_async_engine
from sqlalchemy.pool import StaticPool

from app.etl import job_runner
from app.etl import job_registry
from app.db.base import SqliteBase
from app.db.models.etl_run import EtlRun
from app.db.models.external_api import Campaign, DataDepo
from app.utils.etl_run_utils import start_run


SNAPSHOT = Path(__file__).parent / "fixtures" / "etl_registry_baseline.json"


def collect_registry():
    return {
        "scheduled": list(job_runner.DEFAULT_SCHEDULED_SOURCES),
        "executors": [[name, function.__name__] for name, function in job_runner.PIPELINE_EXECUTORS.items()],
        "models": [[name, model.__module__ + "." + model.__qualname__]
                   for name, model in job_runner.SOURCE_MODELS.items()],
        "date_columns": list(map(list, job_runner.SOURCE_DATE_COLUMNS.items())),
    }


def test_etl_registry_matches_pre_refactor_baseline():
    assert collect_registry() == json.loads(SNAPSHOT.read_text(encoding="utf-8"))


def test_registry_exports_share_mutable_mapping():
    from app.api.v1.endpoint import feature
    import run_scheduled_etl

    assert job_runner.SOURCE_MODELS is job_registry.SOURCE_MODELS
    assert job_runner.SOURCE_DATE_COLUMNS is job_registry.SOURCE_DATE_COLUMNS
    assert feature.execute_update_job.__globals__["PIPELINE_EXECUTORS"] is job_runner.PIPELINE_EXECUTORS
    assert run_scheduled_etl.DEFAULT_SCHEDULED_SOURCES is job_runner.DEFAULT_SCHEDULED_SOURCES
    sentinel = object()
    job_runner.PIPELINE_EXECUTORS["synthetic"] = sentinel
    try:
        assert job_runner.PIPELINE_EXECUTORS.get("synthetic") is sentinel
    finally:
        del job_runner.PIPELINE_EXECUTORS["synthetic"]


def test_special_auto_windows_and_manual_delegation(monkeypatch):
    class FixedDateTime(datetime):
        @classmethod
        def now(cls, tz=None):
            return cls(2026, 11, 10)

    monkeypatch.setattr(job_runner, "datetime", FixedDateTime)
    assert job_runner.resolve_run_window("tiktok_insights", "auto", None, None) == (date(2026, 11, 10),) * 2
    assert job_runner.resolve_run_window("apple_install", "auto", None, None) == (date(2026, 11, 5),) * 2
    for source in ("adjust_callbacks", "unique_campaign", "apple_report_request"):
        assert job_runner.resolve_run_window(source, "auto", None, None) == (None, None)
    resolver = Mock(return_value=("start", "end"))
    monkeypatch.setattr(job_runner, "resolve_date_window", resolver)
    assert job_runner.resolve_run_window("google_ads", "manual", "start", "end") == ("start", "end")
    resolver.assert_called_once_with("manual", "start", "end")


def test_unknown_source_records_failure(monkeypatch):
    async def scenario():
        engine = create_async_engine("sqlite+aiosqlite:///:memory:", poolclass=StaticPool)
        try:
            async with engine.begin() as connection:
                await connection.run_sync(SqliteBase.metadata.create_all)
            factory = async_sessionmaker(engine, expire_on_commit=False)
            monkeypatch.setattr(job_runner, "sqlite_async_session", factory)
            monkeypatch.setattr(job_runner, "GoogleSheetApi", lambda: None)
            async with factory() as session:
                run_id = await start_run(session, source="synthetic_unknown", mode="manual",
                                         window_start=None, window_end=None, triggered_by="test")
            result = await job_runner.execute_update_job(
                run_id=run_id, data="synthetic_unknown", types="manual", start_date=None, end_date=None,
            )
            async with factory() as session:
                run = await session.scalar(select(EtlRun).where(EtlRun.run_id == run_id))
                assert not result["success"] and run.status == "failed"
                assert run.error_detail == "Please chose one data to update!"
        finally:
            await engine.dispose()

    asyncio.run(scenario())


def test_source_row_counts_respect_date_window_and_deposit_source():
    async def scenario():
        engine = create_async_engine("sqlite+aiosqlite:///:memory:", poolclass=StaticPool)
        try:
            async with engine.begin() as connection:
                await connection.run_sync(SqliteBase.metadata.create_all)
            factory = async_sessionmaker(engine, expire_on_commit=False)
            day, outside = date(2026, 11, 1), date(2026, 11, 2)
            async with factory() as session:
                session.add(Campaign(campaign_id="synthetic", campaign_name="Synthetic",
                                     ad_source="google_ads", ad_type="user_acquisition",
                                     created_at=datetime(2026, 11, 1)))
                await session.commit()
                session.add_all([
                    DataDepo(user_id=user, tanggal_regis=record_day, campaign_id="synthetic", tag=tag, pull_date=day)
                    for user, record_day, tag in ((1, day, "Google"), (2, day, "web"), (3, outside, "facebook"))
                ])
                await session.commit()
                assert await job_runner.count_source_rows(session, "app_first_deposit", day, day) == 1
                assert await job_runner.count_source_rows(session, "first_deposit", day, day) == 1
                assert await job_runner.count_source_rows(session, "app_first_deposit") == 2
                assert await job_runner.count_source_rows(session, "synthetic_unknown", day, day) is None
        finally:
            await engine.dispose()

    asyncio.run(scenario())
