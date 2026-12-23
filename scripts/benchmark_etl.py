"""Benchmark selected ETL pipelines using synthetic input and temporary SQLite.

Run from the project root: python -m scripts.benchmark_etl --sizes 30 300 1000
Results measure Python allocations, not total process memory; tracemalloc adds
overhead. No provider calls or application database connections are made.
"""

from __future__ import annotations

import argparse
import asyncio
import gc
import json
import statistics
import tempfile
import tracemalloc
from datetime import date, timedelta
from pathlib import Path
from time import perf_counter
from types import SimpleNamespace

from sqlalchemy import func, select
from sqlalchemy.ext.asyncio import async_sessionmaker, create_async_engine

import app.db.models  # noqa: F401
from app.db.base import SqliteBase
from app.db.models.external_api import AllSubscription, DataDepo, FirstSubs, StgAdsRaw
from app.etl.pipeline_core import DateWindowPipelineRunner
from app.etl.pipelines import GoogleSheetApi
from app.etl.transform import ALL_SUBSCRIPTION_COLUMNS, FIRST_SUBS_COLUMNS


START = date(2020, 1, 1)
SOURCES = ("app_first_deposit", "first_subs", "all_subscription")


def synthetic_input(source: str, size: int) -> tuple[list, date]:
    if source == "app_first_deposit":
        return ([{
            "id": str(i + 1), "email": "benchmark@example.com", "tgl_regis": START.isoformat(),
            "campaign_id": "benchmark", "Status\nNew / Existing": "New",
            "First Depo $": "25", "source_name": "google",
        } for i in range(size)], START)
    if source == "first_subs":
        return ([list(FIRST_SUBS_COLUMNS)] + [
            [(START + timedelta(days=i)).isoformat(), 2, 1, 100, 1, 60, 0, 40]
            for i in range(size)
        ], START + timedelta(days=size - 1))
    if source == "all_subscription":
        return ([list(ALL_SUBSCRIPTION_COLUMNS)] + [
            [(START + timedelta(days=i)).isoformat(), 4, 100, 2, 40, 3]
            for i in range(size)
        ], START + timedelta(days=size - 1))
    raise ValueError(f"Unsupported source: {source}")


async def benchmark_once(source: str, size: int) -> dict:
    raw_rows, end = synthetic_input(source, size)

    async def fetch():
        return raw_rows

    pipeline = GoogleSheetApi.__new__(GoogleSheetApi)
    DateWindowPipelineRunner.__init__(pipeline)
    pipeline.extractor = SimpleNamespace(**{
        f"fetch_{source}_rows" if source != "app_first_deposit" else "fetch_app_first_deposit_records": fetch,
        f"{source}_sheet_range": "synthetic",
    })
    model = {"app_first_deposit": DataDepo, "first_subs": FirstSubs,
             "all_subscription": AllSubscription}[source]

    with tempfile.TemporaryDirectory(prefix="tf-etl-benchmark-") as directory:
        db_path = Path(directory) / "benchmark.sqlite"
        engine = create_async_engine(f"sqlite+aiosqlite:///{db_path.as_posix()}")
        try:
            async with engine.begin() as connection:
                await connection.run_sync(SqliteBase.metadata.create_all)
            factory = async_sessionmaker(engine, expire_on_commit=False)
            async with factory() as session:
                gc.collect()
                tracemalloc.start()
                baseline, _ = tracemalloc.get_traced_memory()
                started = perf_counter()
                try:
                    message = await getattr(pipeline, source)(session, START, end, "manual", "benchmark")
                    elapsed_ms = (perf_counter() - started) * 1000
                    _, peak = tracemalloc.get_traced_memory()
                finally:
                    tracemalloc.stop()
                target_count = await session.scalar(select(func.count()).select_from(model))
                staged_count = await session.scalar(select(func.count()).select_from(StgAdsRaw))
                if message != "Data is being updated!" or target_count != size or staged_count != size:
                    raise RuntimeError(f"Unexpected result for {source}: {message}, {target_count}, {staged_count}")
                return {"duration_ms": round(elapsed_ms, 1),
                        "python_peak_increase_mib": round((peak - baseline) / 1048576, 2),
                        "target_rows": target_count, "staged_rows": staged_count}
        finally:
            await engine.dispose()


async def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--sizes", nargs="+", type=int, default=[30, 300, 1000])
    parser.add_argument("--repeats", type=int, default=3)
    args = parser.parse_args()
    if args.repeats < 1 or any(size < 1 or size > 10000 for size in args.sizes):
        parser.error("repeats must be positive and sizes must be between 1 and 10000")
    for source in SOURCES:
        for size in args.sizes:
            runs = [await benchmark_once(source, size) for _ in range(args.repeats)]
            print(json.dumps({"source": source, "input_rows": size, "runs": runs,
                              "median_ms": round(statistics.median(r["duration_ms"] for r in runs), 1),
                              "max_python_peak_increase_mib": max(r["python_peak_increase_mib"] for r in runs)}),
                  flush=True)


if __name__ == "__main__":
    asyncio.run(main())
