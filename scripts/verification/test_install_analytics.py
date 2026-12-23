"""Characterize install analytics against synthetic SQLite records."""

import asyncio
from datetime import date

from sqlalchemy.ext.asyncio import async_sessionmaker, create_async_engine

from app.api.v1.functions.fetch_install import fetch_install_analytics_payload
from app.db.models.external_api import AppleInstall, PlayConsoleInstallMetrics


def test_install_analytics_filters_periods_and_empty_results(tmp_path):
    async def scenario():
        engine = create_async_engine(f"sqlite+aiosqlite:///{(tmp_path / 'install.db').as_posix()}")
        try:
            async with engine.begin() as connection:
                await connection.run_sync(PlayConsoleInstallMetrics.__table__.create)
                await connection.run_sync(AppleInstall.__table__.create)
            factory = async_sessionmaker(engine, expire_on_commit=False)
            day, previous = date(2026, 11, 1), date(2026, 10, 31)
            async with factory() as session:
                session.add_all([
                    PlayConsoleInstallMetrics(date=day, package_name="app", country="ID",
                                              installers=10, uninstallers=2, active_devices=50, pull_date=day),
                    PlayConsoleInstallMetrics(date=day, package_name="app", country="SG",
                                              installers=5, uninstallers=1, active_devices=20, pull_date=day),
                    PlayConsoleInstallMetrics(date=previous, package_name="app", country="ID",
                                              installers=4, uninstallers=1, active_devices=40, pull_date=day),
                    AppleInstall(date=day, first_time_downloads=6, redownloads=1,
                                 total_downloads=7, deletions=None, active_devices=30, pull_date=day),
                    AppleInstall(date=previous, first_time_downloads=2, redownloads=0,
                                 total_downloads=2, deletions=1, active_devices=20, pull_date=day),
                ])
                await session.commit()
                all_data = await fetch_install_analytics_payload(session, start_date=day, end_date=day)
                assert all_data["filters"] == {"package_name": "all", "country": "all",
                                               "packages": ["app"], "countries": ["ID", "SG"]}
                assert all_data["metrics"]["current_period"]["metrics"] == {
                    "installers": 15, "uninstallers": 3, "net_installs": 12,
                    "active_devices": 70, "churn_rate": 20.0,
                }
                assert all_data["all_time"]["installers"] == 19
                assert all_data["apple"]["metrics"]["current_period"]["metrics"] == {
                    "total_downloads": 7, "deletions": 0, "active_devices": 30,
                }
                assert all_data["apple"]["all_time"]["total_downloads"] == 9
                assert all_data["daily_rows"] == [{"date": "2026-11-01", "installers": 15,
                                                   "uninstallers": 3, "active_devices": 70, "net_installs": 12}]

                filtered = await fetch_install_analytics_payload(
                    session, start_date=day, end_date=day, package_name=" app ", country="ID")
                assert filtered["filters"]["package_name"] == "app" and filtered["filters"]["country"] == "ID"
                assert filtered["metrics"]["current_period"]["metrics"]["installers"] == 10
                assert filtered["metrics"]["previous_period"]["metrics"]["installers"] == 4
                assert filtered["all_time"]["installers"] == 14
                assert filtered["apple"] == all_data["apple"]

                empty = await fetch_install_analytics_payload(
                    session, start_date=day, end_date=day, package_name="missing")
                assert empty["daily_rows"] == [] and empty["package_rows"] == []
                assert empty["metrics"]["current_period"]["metrics"]["installers"] == 0
                assert empty["all_time"]["installers"] == 0
        finally:
            await engine.dispose()

    asyncio.run(scenario())
