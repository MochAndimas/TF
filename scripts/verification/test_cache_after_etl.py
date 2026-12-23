"""Characterize ETL cache invalidation across isolated backend and scheduler processes."""

import asyncio
import multiprocessing
from datetime import datetime
from types import SimpleNamespace

import pandas as pd
from sqlalchemy import text
from sqlalchemy.ext.asyncio import async_sessionmaker, create_async_engine

from app.db.models.etl_run import EtlRun


def _process_worker(connection, database_path):
    """Run real job dispatch with a synthetic executor and an isolated database."""
    from app.api.v1.endpoint import feature
    from app.etl import job_runner
    from app.schemas.feature import UpdateData
    from app.utils.analytics_cache import campaign_dataframe_cache
    from run_scheduled_etl import run_sources

    engine = create_async_engine(f"sqlite+aiosqlite:///{database_path}")
    factory = async_sessionmaker(engine, expire_on_commit=False)
    job_runner.sqlite_async_session = factory
    job_runner.GoogleSheetApi = lambda: None

    async def count_rows(*args, **kwargs):
        return 1

    job_runner.count_source_rows = count_rows
    next_value = None

    async def synthetic_executor(_pipeline, session, _mode, _start, _end, _run_id):
        await session.execute(text("UPDATE synthetic_value SET value = :value"), {"value": next_value})
        await session.commit()
        return "Data is being updated!"

    job_runner.PIPELINE_EXECUTORS["google_ads"] = synthetic_executor

    async def read_cached():
        key = ("campaign", "synthetic")
        cached = campaign_dataframe_cache.get(key)
        if cached is None:
            async with factory() as session:
                value = (await session.execute(text("SELECT value FROM synthetic_value"))).scalar_one()
            cached = campaign_dataframe_cache.set(key, pd.DataFrame({"value": [value]}))
        return int(cached.iloc[0]["value"])

    async def run_manual():
        completed = asyncio.Event()
        result = {}
        original = job_runner.execute_update_job

        async def capture_job(**kwargs):
            try:
                result.update(await original(**kwargs))
            finally:
                completed.set()

        feature.execute_update_job = capture_job
        async with factory() as session:
            accepted = await feature.update_data(
                response=UpdateData(data="google_ads", types="manual",
                                    start_date=datetime(2026, 11, 1), end_date=datetime(2026, 11, 1)),
                session=session, current_user=SimpleNamespace(user_id="synthetic"),
            )
        await asyncio.wait_for(completed.wait(), timeout=30)
        return accepted.status, result.get("success")

    async def run_scheduled():
        return await run_sources(sources=["google_ads"], triggered_by="synthetic", fail_fast=True)

    try:
        while True:
            command, value = connection.recv()
            if command == "stop":
                break
            if command == "read":
                connection.send(("ok", asyncio.run(read_cached())))
            else:
                next_value = value
                result = asyncio.run(run_manual() if command == "manual" else run_scheduled())
                connection.send(("ok", result))
    except BaseException as error:
        connection.send(("error", repr(error)))
    finally:
        asyncio.run(engine.dispose())
        connection.close()


def test_manual_and_scheduler_invalidate_only_their_own_process(tmp_path):
    async def initialize():
        engine = create_async_engine(f"sqlite+aiosqlite:///{database_path}")
        try:
            async with engine.begin() as connection:
                await connection.run_sync(EtlRun.__table__.create)
                await connection.execute(text("CREATE TABLE synthetic_value (value INTEGER NOT NULL)"))
                await connection.execute(text("INSERT INTO synthetic_value VALUES (1)"))
        finally:
            await engine.dispose()

    database_path = (tmp_path / "cache-isolated.db").as_posix()
    asyncio.run(initialize())
    context = multiprocessing.get_context("spawn")
    workers = []
    try:
        for _ in range(2):
            parent, child = context.Pipe()
            process = context.Process(target=_process_worker, args=(child, database_path))
            process.start()
            child.close()
            workers.append((parent, process))

        def request(worker, command, value=None):
            connection, process = worker
            connection.send((command, value))
            assert connection.poll(120), f"worker timed out: {command}, exit={process.exitcode}"
            status, result = connection.recv()
            assert status == "ok", result
            return result

        backend, scheduler = workers
        assert request(backend, "read") == request(scheduler, "read") == 1
        assert request(backend, "manual", 2) == ("queued", True)
        assert request(backend, "read") == 2
        assert request(scheduler, "read") == 1
        assert request(scheduler, "scheduled", 3) == 0
        assert request(scheduler, "read") == 3
        assert request(backend, "read") == 2
    finally:
        for connection, process in workers:
            if process.is_alive():
                connection.send(("stop", None))
                process.join(15)
            if process.is_alive():
                process.terminate()
                process.join()
            connection.close()
