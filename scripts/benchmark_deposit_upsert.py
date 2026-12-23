"""Compare existing and experimental deposit upserts in disposable databases."""

import argparse
import asyncio
import json
import statistics
import tempfile
from datetime import date
from pathlib import Path
from time import perf_counter

from sqlalchemy import select
from sqlalchemy.ext.asyncio import async_sessionmaker, create_async_engine

import app.db.models  # noqa: F401
from app.db.base import SqliteBase
from app.db.models.external_api import Campaign, DataDepo
from app.etl.load import build_first_deposit_rows, upsert_first_deposit_rows
from app.etl.transform import parse_app_first_deposit_dataframe
from scripts.benchmark_etl import synthetic_input
from scripts.experimental_deposit_upsert import upsert_deposits_experimental, upsert_deposits_with_savepoints


async def run_once(rows, loader, path):
    engine = create_async_engine(f"sqlite+aiosqlite:///{path.as_posix()}")
    try:
        async with engine.begin() as connection:
            await connection.run_sync(SqliteBase.metadata.create_all)
        async with async_sessionmaker(engine, expire_on_commit=False)() as session:
            started = perf_counter()
            await loader(session, rows)
            await session.commit()
            elapsed = (perf_counter() - started) * 1000
            deposits = (await session.scalars(select(DataDepo).order_by(DataDepo.user_id))).all()
            columns = [column.key for column in DataDepo.__table__.columns]
            snapshot = [tuple(getattr(row, column) for column in columns) for row in deposits]
            campaigns = (await session.scalars(select(Campaign).order_by(Campaign.campaign_id))).all()
            snapshot_campaigns = [(r.campaign_id, r.campaign_name, r.ad_source, r.ad_type) for r in campaigns]
            return elapsed, (snapshot, snapshot_campaigns)
    finally:
        await engine.dispose()


async def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--sizes", nargs="+", type=int, default=[30, 300, 1000])
    parser.add_argument("--repeats", type=int, default=3)
    args = parser.parse_args()
    if args.repeats < 1 or any(not 1 <= n <= 10000 for n in args.sizes):
        parser.error("repeats must be positive and sizes must be between 1 and 10000")
    for size in args.sizes:
        raw, _ = synthetic_input("app_first_deposit", size)
        rows = build_first_deposit_rows(parse_app_first_deposit_dataframe(raw), date(2026, 1, 1))
        times = {"current": [], "candidate": [], "savepoint": []}
        with tempfile.TemporaryDirectory(prefix="tf-deposit-compare-") as directory:
            for iteration in range(args.repeats):
                loaders = [("current", upsert_first_deposit_rows), ("candidate", upsert_deposits_experimental),
                           ("savepoint", upsert_deposits_with_savepoints)]
                if iteration % 2:
                    loaders.reverse()
                snapshots = {}
                for name, loader in loaders:
                    elapsed, snapshots[name] = await run_once(rows, loader, Path(directory) / f"{name}-{iteration}.db")
                    times[name].append(round(elapsed, 1))
                if snapshots["current"] != snapshots["candidate"] or snapshots["current"] != snapshots["savepoint"]:
                    raise RuntimeError(f"Different result at size {size}, iteration {iteration}")
        print(json.dumps({"rows": size, "runs_ms": times,
                          "median_ms": {key: round(statistics.median(value), 1) for key, value in times.items()},
                          "snapshots_equal": True}), flush=True)


if __name__ == "__main__":
    asyncio.run(main())
