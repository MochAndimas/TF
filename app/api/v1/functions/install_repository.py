"""Read install analytics data from SQLite."""

from datetime import date

import pandas as pd
from sqlalchemy import func, select
from sqlalchemy.ext.asyncio import AsyncSession

from app.db.models.external_api import AppleInstall, PlayConsoleInstallMetrics


async def _read_rows(
    session: AsyncSession,
    *,
    start_date: date,
    end_date: date,
    package_name: str | None = None,
    country: str | None = None,
) -> pd.DataFrame:
    filters = [PlayConsoleInstallMetrics.date.between(start_date, end_date)]
    if package_name:
        filters.append(PlayConsoleInstallMetrics.package_name == package_name)
    if country:
        filters.append(PlayConsoleInstallMetrics.country == country)

    query = (
        select(
            PlayConsoleInstallMetrics.date.label("date"),
            PlayConsoleInstallMetrics.package_name.label("package_name"),
            PlayConsoleInstallMetrics.country.label("country"),
            func.sum(PlayConsoleInstallMetrics.installers).label("installers"),
            func.sum(PlayConsoleInstallMetrics.uninstallers).label("uninstallers"),
            func.sum(PlayConsoleInstallMetrics.active_devices).label("active_devices"),
        )
        .where(*filters)
        .group_by(
            PlayConsoleInstallMetrics.date,
            PlayConsoleInstallMetrics.package_name,
            PlayConsoleInstallMetrics.country,
        )
        .order_by(PlayConsoleInstallMetrics.date, PlayConsoleInstallMetrics.package_name, PlayConsoleInstallMetrics.country)
    )
    rows = (await session.execute(query)).fetchall()
    if not rows:
        return pd.DataFrame(columns=["date", "package_name", "country", "installers", "uninstallers", "active_devices"])

    df = pd.DataFrame(rows)
    df["date"] = pd.to_datetime(df["date"]).dt.date
    for column in ("installers", "uninstallers", "active_devices"):
        df[column] = pd.to_numeric(df[column], errors="coerce").fillna(0).astype(int)
    for column in ("package_name", "country"):
        df[column] = df[column].fillna("").astype(str)
    return df

async def _filter_options(
    session: AsyncSession,
    *,
    start_date: date,
    end_date: date,
) -> dict[str, list[str]]:
    query = (
        select(
            PlayConsoleInstallMetrics.package_name.label("package_name"),
            PlayConsoleInstallMetrics.country.label("country"),
        )
        .where(PlayConsoleInstallMetrics.date.between(start_date, end_date))
        .group_by(PlayConsoleInstallMetrics.package_name, PlayConsoleInstallMetrics.country)
        .order_by(PlayConsoleInstallMetrics.package_name, PlayConsoleInstallMetrics.country)
    )
    rows = (await session.execute(query)).fetchall()
    packages = sorted({str(row.package_name) for row in rows if row.package_name})
    countries = sorted({str(row.country) for row in rows if row.country})
    return {"packages": packages, "countries": countries}

async def _all_time_installers(
    session: AsyncSession,
    *,
    package_name: str | None = None,
    country: str | None = None,
) -> int:
    filters = []
    if package_name:
        filters.append(PlayConsoleInstallMetrics.package_name == package_name)
    if country:
        filters.append(PlayConsoleInstallMetrics.country == country)

    query = select(func.coalesce(func.sum(PlayConsoleInstallMetrics.installers), 0))
    if filters:
        query = query.where(*filters)
    value = (await session.execute(query)).scalar_one()
    return int(value or 0)

async def _read_apple_rows(
    session: AsyncSession,
    *,
    start_date: date,
    end_date: date,
) -> pd.DataFrame:
    query = (
        select(
            AppleInstall.date.label("date"),
            AppleInstall.total_downloads.label("total_downloads"),
            AppleInstall.deletions.label("deletions"),
            AppleInstall.active_devices.label("active_devices"),
        )
        .where(AppleInstall.date.between(start_date, end_date))
        .order_by(AppleInstall.date)
    )
    rows = (await session.execute(query)).fetchall()
    if not rows:
        return pd.DataFrame(columns=["date", "total_downloads", "deletions", "active_devices"])

    df = pd.DataFrame(rows)
    df["date"] = pd.to_datetime(df["date"]).dt.date
    for column in ("total_downloads", "deletions", "active_devices"):
        df[column] = pd.to_numeric(df[column], errors="coerce").fillna(0).astype(int)
    return df

async def _all_time_apple_downloads(session: AsyncSession) -> int:
    query = select(func.coalesce(func.sum(AppleInstall.total_downloads), 0))
    value = (await session.execute(query)).scalar_one()
    return int(value or 0)
