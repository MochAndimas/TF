"""Profile app-first-deposit stages using synthetic input and temporary SQLite.

Run: python -m scripts.profile_app_first_deposit --sizes 30 300 1000 --repeats 3
Timings include tracemalloc overhead; Python allocation peaks exclude native RSS.
"""

from __future__ import annotations

import argparse
import asyncio
import gc
import json
import statistics
import tempfile
import tracemalloc
from dataclasses import replace
from pathlib import Path
from time import perf_counter
from types import SimpleNamespace

from sqlalchemy import func, select
from sqlalchemy.ext.asyncio import async_sessionmaker, create_async_engine

import app.db.models  # noqa: F401
from app.db.base import SqliteBase
from app.db.models.external_api import DataDepo, StgAdsRaw
from app.etl.pipeline_core import DateWindowPipelineRunner
from app.etl.pipelines import GoogleSheetApi
from scripts.benchmark_etl import START, synthetic_input


STAGES = ("extract", "stage", "parse", "validate", "build_rows", "delete_window", "load_rows")


def instrument(spec, measurements):
    """Wrap spec callbacks without changing their arguments, results, or ordering."""
    def async_wrapper(name, callback):
        async def measured(*args, **kwargs):
            baseline, _ = tracemalloc.get_traced_memory()
            tracemalloc.reset_peak()
            started = perf_counter()
            result = await callback(*args, **kwargs)
            duration = (perf_counter() - started) * 1000
            _, peak = tracemalloc.get_traced_memory()
            measurements[name] = {"ms": duration, "peak_mib": max(0, peak - baseline) / 1048576}
            return result
        return measured

    def sync_wrapper(name, callback):
        def measured(*args, **kwargs):
            baseline, _ = tracemalloc.get_traced_memory()
            tracemalloc.reset_peak()
            started = perf_counter()
            result = callback(*args, **kwargs)
            duration = (perf_counter() - started) * 1000
            _, peak = tracemalloc.get_traced_memory()
            measurements[name] = {"ms": duration, "peak_mib": max(0, peak - baseline) / 1048576}
            return result
        return measured

    changes = {name: async_wrapper(name, getattr(spec, name))
               for name in ("extract", "stage", "delete_window", "load_rows")}
    changes.update({name: sync_wrapper(name, getattr(spec, name))
                    for name in ("parse", "validate", "build_rows")})
    return replace(spec, **changes)


class ProfilePipeline(GoogleSheetApi):
    async def _run_date_window_pipeline(self, *, spec, **kwargs):
        return await super()._run_date_window_pipeline(spec=instrument(spec, self.measurements), **kwargs)


async def profile_once(size: int) -> dict:
    raw_rows, end = synthetic_input("app_first_deposit", size)

    async def fetch():
        return raw_rows

    pipeline = ProfilePipeline.__new__(ProfilePipeline)
    DateWindowPipelineRunner.__init__(pipeline)
    pipeline.extractor = SimpleNamespace(fetch_app_first_deposit_records=fetch)
    pipeline.measurements = {}
    with tempfile.TemporaryDirectory(prefix="tf-etl-profile-") as directory:
        db_path = Path(directory) / "profile.sqlite"
        engine = create_async_engine(f"sqlite+aiosqlite:///{db_path.as_posix()}")
        try:
            async with engine.begin() as connection:
                await connection.run_sync(SqliteBase.metadata.create_all)
            factory = async_sessionmaker(engine, expire_on_commit=False)
            async with factory() as session:
                gc.collect()
                tracemalloc.start()
                started = perf_counter()
                try:
                    message = await pipeline.app_first_deposit(session, START, end, "manual", "profile")
                    total = (perf_counter() - started) * 1000
                finally:
                    tracemalloc.stop()
                target = await session.scalar(select(func.count()).select_from(DataDepo))
                staged = await session.scalar(select(func.count()).select_from(StgAdsRaw))
                if message != "Data is being updated!" or target != size or staged != size:
                    raise RuntimeError(f"Unexpected result: {message}, target={target}, staged={staged}")
                if set(pipeline.measurements) != set(STAGES):
                    raise RuntimeError("A profiled stage did not run")
                return {"total_ms": total, "stages": pipeline.measurements}
        finally:
            await engine.dispose()


async def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--sizes", nargs="+", type=int, default=[30, 300, 1000])
    parser.add_argument("--repeats", type=int, default=3)
    args = parser.parse_args()
    if args.repeats < 1 or any(size < 1 or size > 10000 for size in args.sizes):
        parser.error("repeats must be positive and sizes must be between 1 and 10000")
    for size in args.sizes:
        runs = [await profile_once(size) for _ in range(args.repeats)]
        stages = {
            name: {
                "median_ms": round(statistics.median(run["stages"][name]["ms"] for run in runs), 1),
                "max_python_peak_increase_mib": round(max(run["stages"][name]["peak_mib"] for run in runs), 2),
            } for name in STAGES
        }
        print(json.dumps({"rows": size, "repeats": args.repeats,
                          "total_median_ms": round(statistics.median(r["total_ms"] for r in runs), 1),
                          "stages": stages}), flush=True)


if __name__ == "__main__":
    asyncio.run(main())
