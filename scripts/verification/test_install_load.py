"""Verify install builders and direct upserts against temporary SQLite."""

import asyncio
from datetime import date

import pandas as pd
import pytest
from sqlalchemy import select
from sqlalchemy.ext.asyncio import async_sessionmaker, create_async_engine

import app.db.models  # noqa: F401
from app.db.base import SqliteBase
from app.db.models.external_api import AppleInstall, PlayConsoleInstallMetrics
from app.etl import install_load, load


@pytest.mark.parametrize(
    "builder,row,expected",
    [
        ("build_apple_install_rows", {"date": date(2026, 11, 1), "first_time_downloads": 3,
          "redownloads": 1, "total_downloads": 4, "deletions": None, "active_devices": float("nan")},
         {"first_time_downloads": 3, "total_downloads": 4, "deletions": None, "active_devices": None}),
        ("build_play_console_install_rows", {"date": date(2026, 11, 1), "package_name": "app",
          "country": "ID", "installers": 3, "uninstallers": 1, "active_devices": 2},
         {"package_name": "app", "country": "ID", "installers": 3, "active_devices": 2}),
    ],
)
def test_install_builder_and_legacy_import(builder, row, expected):
    assert getattr(load, builder) is getattr(install_load, builder)
    result = getattr(load, builder)(pd.DataFrame([row]), date(2026, 11, 2))[0]
    assert {key: result[key] for key in expected} == expected
    assert result["date"] == date(2026, 11, 1)
    assert result["pull_date"] == date(2026, 11, 2)


@pytest.mark.parametrize(
    "model,upsert,delete_window,row,changed",
    [
        (AppleInstall, "upsert_apple_install_rows", "delete_apple_install_rows_in_window",
         {"first_time_downloads": 3, "redownloads": 1, "total_downloads": 4,
          "deletions": None, "active_devices": None}, "first_time_downloads"),
        (PlayConsoleInstallMetrics, "upsert_play_console_install_rows", "delete_play_console_install_rows_in_window",
         {"package_name": "app", "country": "ID", "installers": 3,
          "uninstallers": 1, "active_devices": 2}, "installers"),
    ],
)
def test_install_upsert_and_window_delete(tmp_path, model, upsert, delete_window, row, changed):
    async def scenario():
        engine = create_async_engine(f"sqlite+aiosqlite:///{(tmp_path / 'install.db').as_posix()}")
        try:
            async with engine.begin() as connection:
                await connection.run_sync(SqliteBase.metadata.create_all)
            factory = async_sessionmaker(engine, expire_on_commit=False)
            async with factory() as session:
                day = date(2026, 11, 1)
                payload = {**row, "date": day, "pull_date": day}
                assert getattr(load, upsert) is getattr(install_load, upsert)
                await getattr(load, upsert)(session, [payload])
                await getattr(load, upsert)(session, [{**payload, changed: 7}])
                await session.commit()
                records = (await session.scalars(select(model))).all()
                assert len(records) == 1 and getattr(records[0], changed) == 7
                assert getattr(load, delete_window) is getattr(install_load, delete_window)
                assert await getattr(load, delete_window)(session, window_start=day, window_end=day) == 1
                assert (await session.scalars(select(model))).all() == []
        finally:
            await engine.dispose()

    asyncio.run(scenario())
