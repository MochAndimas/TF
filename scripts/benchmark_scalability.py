"""Profile representative analytics on a disposable synthetic SQLite database.

Run from the project root: python -m scripts.benchmark_scalability
ASGI requests use no network. Measurements are descriptive, not capacity targets.
"""

import asyncio
import json
import os
import platform
import sqlite3
import statistics
import tempfile
from contextlib import closing
from datetime import date, datetime, timedelta
from pathlib import Path
from time import perf_counter
from types import SimpleNamespace
from unittest.mock import patch

import httpx
from fastapi import FastAPI
from sqlalchemy import event, text
from sqlalchemy.ext.asyncio import async_sessionmaker, create_async_engine

import app.db.models  # noqa: F401
from app.api.v1.endpoint import campaign, deposit_revenue, install, instagram_token
from app.db.base import SqliteBase
from app.db.models.external_api import (
    AllDepo, AppleInstall, Campaign, DailyRegister, DataDepo, DataMsDeposit, FirstDepo,
    GoogleAds, InstagramInsights, InstagramMediaInsights, PlayConsoleInstallMetrics,
)
from app.db.session import get_db
from app.utils import app_utils
from app.utils.campaign.cache_adapter import CampaignCacheAdapter
from app.utils.user_utils import get_current_user


def resident_memory_mib():
    if os.name == "nt":
        import ctypes
        from ctypes import wintypes

        class ProcessMemoryCounters(ctypes.Structure):
            _fields_ = [("cb", wintypes.DWORD), ("PageFaultCount", wintypes.DWORD),
                        ("PeakWorkingSetSize", ctypes.c_size_t), ("WorkingSetSize", ctypes.c_size_t),
                        ("QuotaPeakPagedPoolUsage", ctypes.c_size_t), ("QuotaPagedPoolUsage", ctypes.c_size_t),
                        ("QuotaPeakNonPagedPoolUsage", ctypes.c_size_t), ("QuotaNonPagedPoolUsage", ctypes.c_size_t),
                        ("PagefileUsage", ctypes.c_size_t), ("PeakPagefileUsage", ctypes.c_size_t)]

        counters = ProcessMemoryCounters()
        counters.cb = ctypes.sizeof(counters)
        get_process = ctypes.windll.kernel32.GetCurrentProcess
        get_process.restype = wintypes.HANDLE
        read_memory = ctypes.windll.psapi.GetProcessMemoryInfo
        read_memory.argtypes = [wintypes.HANDLE, ctypes.POINTER(ProcessMemoryCounters), wintypes.DWORD]
        read_memory.restype = wintypes.BOOL
        if not read_memory(get_process(), ctypes.byref(counters), counters.cb):
            raise OSError("Cannot read process memory")
        return round(counters.WorkingSetSize / 1048576, 2)
    import resource
    return round(resource.getrusage(resource.RUSAGE_SELF).ru_maxrss / 1024, 2)


async def run():
    start, days, campaign_count = date(2026, 8, 1), 90, 75
    end = start + timedelta(days=days - 1)
    with tempfile.TemporaryDirectory(prefix="tf-scale-") as directory:
        path = Path(directory) / "synthetic.db"
        engine = create_async_engine(f"sqlite+aiosqlite:///{path.as_posix()}")
        sql_stats = {}
        frames = {}
        active_request = {"label": "setup"}

        @event.listens_for(engine.sync_engine, "before_cursor_execute")
        def before_execute(_conn, _cursor, _statement, _parameters, context, _many):
            context._benchmark_started = perf_counter()

        @event.listens_for(engine.sync_engine, "after_cursor_execute")
        def after_execute(_conn, _cursor, statement, _parameters, context, _many):
            label = active_request["label"]
            if label != "setup":
                normalized = " ".join(statement.split())[:180]
                key = (label, normalized)
                entry = sql_stats.setdefault(key, {"count": 0, "total_ms": 0.0})
                entry["count"] += 1
                entry["total_ms"] += (perf_counter() - context._benchmark_started) * 1000

        try:
            async with engine.begin() as connection:
                await connection.run_sync(SqliteBase.metadata.create_all)
                initial_pages = await connection.scalar(text("PRAGMA page_count"))
                page_size = await connection.scalar(text("PRAGMA page_size"))
            factory = async_sessionmaker(engine, expire_on_commit=False)
            async with factory() as session:
                session.add_all([Campaign(campaign_id=f"C{i}", campaign_name=f"GG - UA - {i}",
                                          ad_source="google_ads", ad_type="user_acquisition",
                                          created_at=datetime(2026, 11, 1)) for i in range(campaign_count)])
                await session.commit()
                rows = []
                counts = {"ads": 0, "register": 0, "login": 0, "deposit": 0,
                          "instagram_media": 0, "play_install": 0}
                for offset in range(days):
                    day = start + timedelta(days=offset)
                    rows.extend([
                        InstagramInsights(date=day, total_followers=1000 + offset, new_followers=3,
                                          total_engagement=17, likes=11, comments=2, shares=2, saves=2, pull_date=day),
                        AppleInstall(date=day, first_time_downloads=4, redownloads=1,
                                     total_downloads=5, deletions=None, active_devices=20, pull_date=day),
                    ])
                    for model in (AllDepo, FirstDepo):
                        values = {column.name: 3 for column in model.__table__.columns
                                  if column.name not in {"date", "pull_date"}}
                        rows.append(model(**values, date=day, pull_date=day))
                    for country in range(25):
                        rows.append(PlayConsoleInstallMetrics(
                            date=day, package_name="synthetic.app", country=f"S{country}",
                            installers=9, uninstallers=2, active_devices=40, pull_date=day))
                        counts["play_install"] += 1
                    for media in range(4):
                        if counts["instagram_media"] >= 331:
                            break
                        media_id = f"M{offset}-{media}"
                        rows.append(InstagramMediaInsights(
                            date=day, media_id=media_id, media_type="IMAGE", media_product_type="FEED",
                            timestamp=datetime.combine(day, datetime.min.time()), caption="#synthetic", likes=11,
                            comments=2, shares=2, saves=2, reach=80, views=90, total_engagement=17, pull_date=day))
                        counts["instagram_media"] += 1
                    for i in range(campaign_count):
                        cid = f"C{i}"
                        rows.append(GoogleAds(date=day, campaign_id=cid, campaign_name=f"GG - UA - {i}",
                                              ad_group="Synthetic", ad_name="Synthetic", cost=100, impressions=70,
                                              clicks=3, leads=2, pull_date=day))
                        counts["ads"] += 1
                        if (offset + i) % 4 == 0:
                            rows.append(DailyRegister(date=day, campaign_id=cid, tag_name="CP1", total_regis=3, pull_date=day))
                            counts["register"] += 1
                        if (offset + i) % 2 == 0 and counts["login"] < 2776:
                            rows.append(DataMsDeposit(email=f"{offset}-{i}@example.invalid", campaign_id=cid,
                                                      tag="CP1", last_activity=day, pull_date=day))
                            counts["login"] += 1
                        if (offset + i) % 10 == 0 and counts["deposit"] < 242:
                            rows.append(DataDepo(user_id=offset * campaign_count + i + 1, tanggal_regis=day,
                                                 campaign_id=cid, first_depo=25, pull_date=day))
                            counts["deposit"] += 1
                session.add_all(rows)
                await session.commit()
                pages = await session.scalar(text("PRAGMA page_count"))

            app = FastAPI()
            application = app_utils.FastApiApp.__new__(app_utils.FastApiApp)
            application.app = app
            application._add_builtin_routes()
            for router in (campaign.router, deposit_revenue.router, install.router, instagram_token.router):
                app.include_router(router)

            async def db_override():
                async with factory() as session:
                    yield session

            async def user_override():
                return SimpleNamespace(role="superadmin")

            app.dependency_overrides[get_db] = db_override
            app.dependency_overrides[get_current_user] = user_override
            paths = {
                "user_acquisition": "/api/campaign/user-acquisition",
                "register": "/api/campaign/internal-register",
                "login": "/api/campaign/login-activity",
                "instagram": "/api/instagram/analytics",
                "install": "/api/install/analytics",
                "deposit": "/api/deposit-revenue/analytics",
                "health": "/health",
            }
            original_set = CampaignCacheAdapter.set

            def record_frame(key, frame):
                label = str(key[1]) if len(key) > 1 else "unknown"
                frames[label] = max(frames.get(label, 0), int(frame.memory_usage(index=True, deep=True).sum()))
                return original_set(key, frame)

            measurements = {}
            rss_before = resident_memory_mib()
            with patch("app.utils.campaign.cache_adapter.analytics_dataframe_cache_enabled", return_value=False), \
                 patch.object(CampaignCacheAdapter, "set", staticmethod(record_frame)), \
                 patch.object(app_utils, "sqlite_async_session", factory):
                async with httpx.AsyncClient(transport=httpx.ASGITransport(app=app), base_url="http://test") as client:
                    for label, url in paths.items():
                        active_request["label"] = label
                        params = {"start_date": start.isoformat(), "end_date": end.isoformat()}
                        timings = []
                        for _ in range(3):
                            started = perf_counter()
                            response = await client.get(url, params=params)
                            timings.append(round((perf_counter() - started) * 1000, 1))
                            if response.status_code != 200:
                                raise RuntimeError(f"{label} returned {response.status_code}")
                        measurements[label] = {"runs_ms": timings, "median_ms": round(statistics.median(timings), 1),
                                               "response_bytes": len(response.content)}
                        if label == "health":
                            measurements[label]["response"] = response.json()
                    concurrent = {}
                    for label in ("user_acquisition", "install"):
                        active_request["label"] = f"{label}_concurrent"
                        params = {"start_date": start.isoformat(), "end_date": end.isoformat()}

                        async def request_one():
                            started = perf_counter()
                            response = await client.get(paths[label], params=params)
                            return response.status_code, round((perf_counter() - started) * 1000, 1)

                        started = perf_counter()
                        results = await asyncio.gather(*(request_one() for _ in range(3)))
                        if any(status != 200 for status, _ in results):
                            raise RuntimeError(f"{label} concurrent requests failed: {results}")
                        concurrent[label] = {"requests": 3, "latency_ms": [duration for _, duration in results],
                                             "wall_ms": round((perf_counter() - started) * 1000, 1)}
            rss_after = resident_memory_mib()
            active_request["label"] = "setup"
            expensive = sorted(({"endpoint": key[0], "sql_prefix": key[1], "calls": value["count"],
                                  "total_cursor_ms": round(value["total_ms"], 2)}
                                 for key, value in sql_stats.items()),
                                key=lambda item: item["total_cursor_ms"], reverse=True)[:5]

            print(json.dumps({"environment": {"python": platform.python_version(), "system": platform.system(),
                                              "days": days, "campaigns": campaign_count,
                                              "synthetic_row_counts": counts,
                                              "requests_per_endpoint": 3, "concurrency": 1,
                                              "cache_enabled": False, "transport": "in-process ASGI"},
                              "database": {"initial_bytes": initial_pages * page_size,
                                           "seeded_bytes": pages * page_size,
                                           "growth_bytes": (pages - initial_pages) * page_size},
                              "memory": {"rss_before_mib": rss_before, "rss_after_mib": rss_after,
                                         "max_dataframe_bytes_by_key": frames},
                              "endpoints": measurements, "concurrent_endpoints": concurrent,
                              "slowest_sql_groups": expensive}), flush=True)
        finally:
            await engine.dispose()

        with closing(sqlite3.connect(path, timeout=0.05)) as writer, \
             closing(sqlite3.connect(path, timeout=0.05)) as contender:
            writer.execute("BEGIN IMMEDIATE")
            started = perf_counter()
            try:
                contender.execute("BEGIN IMMEDIATE")
                outcome = "unexpectedly acquired"
            except sqlite3.OperationalError as error:
                outcome = str(error)
            elapsed = round((perf_counter() - started) * 1000, 1)
            writer.rollback()
            contender.execute("BEGIN IMMEDIATE")
            contender.rollback()
            print(json.dumps({"lock_probe": {"scenario": "two writers, first holds transaction",
                                             "contender_timeout_ms": 50, "outcome": outcome,
                                             "elapsed_ms": elapsed, "acquired_after_release": True}}), flush=True)


if __name__ == "__main__":
    asyncio.run(run())
