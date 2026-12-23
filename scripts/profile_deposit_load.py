"""Measure deposit load using synthetic rows and a disposable SQLite database.

Run: python -m scripts.profile_deposit_load --rows 1000 --repeats 3
SQL preparation is measured between SQLAlchemy's before_execute and
before_cursor_execute events; it includes framework and driver setup overhead.
"""

from __future__ import annotations

import argparse
import asyncio
import gc
import json
import statistics
import tempfile
import tracemalloc
from datetime import date
from pathlib import Path
from time import perf_counter

from sqlalchemy import event, func, select
from sqlalchemy.ext.asyncio import async_sessionmaker, create_async_engine

import app.db.models  # noqa: F401
from app.db.base import SqliteBase
from app.db.models.external_api import DataDepo
from app.etl import load
from app.etl.transform import parse_app_first_deposit_dataframe
from scripts.benchmark_etl import synthetic_input


async def profile_once(size: int, trace: bool) -> dict:
    raw, _ = synthetic_input("app_first_deposit", size)
    rows = load.build_first_deposit_rows(parse_app_first_deposit_dataframe(raw), date(2026, 1, 1))
    with tempfile.TemporaryDirectory(prefix="tf-load-profile-") as directory:
        path = Path(directory) / "profile.sqlite"
        engine = create_async_engine(f"sqlite+aiosqlite:///{path.as_posix()}")
        try:
            async with engine.begin() as connection:
                await connection.run_sync(SqliteBase.metadata.create_all)
            metrics = {"prepare_ms": 0.0, "cursor_ms": 0.0, "execute_count": 0}

            @event.listens_for(engine.sync_engine, "before_execute")
            def before_execute(conn, clauseelement, multiparams, params, execution_options):
                conn.info["profile_execute_started"] = perf_counter()

            @event.listens_for(engine.sync_engine, "before_cursor_execute")
            def before_cursor_execute(conn, cursor, statement, parameters, context, executemany):
                now = perf_counter()
                metrics["prepare_ms"] += (now - conn.info.pop("profile_execute_started", now)) * 1000
                context._profile_cursor_started = now
                metrics["execute_count"] += 1

            @event.listens_for(engine.sync_engine, "after_cursor_execute")
            def after_cursor_execute(conn, cursor, statement, parameters, context, executemany):
                metrics["cursor_ms"] += (perf_counter() - context._profile_cursor_started) * 1000

            original_ensure = load._ensure_campaign_rows_for_deposits

            async def measured_ensure(*args, **kwargs):
                started = perf_counter()
                try:
                    return await original_ensure(*args, **kwargs)
                finally:
                    metrics["campaign_ms"] = (perf_counter() - started) * 1000

            factory = async_sessionmaker(engine, expire_on_commit=False)
            async with factory() as session:
                gc.collect()
                if trace:
                    tracemalloc.start()
                started = perf_counter()
                load._ensure_campaign_rows_for_deposits = measured_ensure
                try:
                    await load.upsert_first_deposit_rows(session, rows)
                    metrics["load_ms"] = (perf_counter() - started) * 1000
                finally:
                    load._ensure_campaign_rows_for_deposits = original_ensure
                    if trace:
                        tracemalloc.stop()
                measured = metrics.copy()
                await session.commit()
                count = await session.scalar(select(func.count()).select_from(DataDepo))
                if count != size:
                    raise RuntimeError(f"Expected {size} rows, got {count}")
            return measured
        finally:
            await engine.dispose()


async def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--rows", type=int, default=1000)
    parser.add_argument("--repeats", type=int, default=3)
    args = parser.parse_args()
    if not 1 <= args.rows <= 10000 or args.repeats < 1:
        parser.error("rows must be 1..10000 and repeats must be positive")
    for trace in (False, True):
        runs = [await profile_once(args.rows, trace) for _ in range(args.repeats)]
        medians = {key: round(statistics.median(run[key] for run in runs), 1)
                   for key in ("load_ms", "campaign_ms", "prepare_ms", "cursor_ms", "execute_count")}
        print(json.dumps({"rows": args.rows, "tracemalloc": trace, "runs": runs,
                          "median": medians}), flush=True)


if __name__ == "__main__":
    asyncio.run(main())
