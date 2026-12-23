"""Build and persist Apple and Play Console install metrics."""

from datetime import date

import pandas as pd
from sqlalchemy import delete
from sqlalchemy.dialects.sqlite import insert as sqlite_insert
from sqlalchemy.ext.asyncio import AsyncSession

from app.db.models.external_api import AppleInstall, PlayConsoleInstallMetrics
from app.etl.load_common import _iter_row_chunks, _optional_int


def build_play_console_install_rows(df: pd.DataFrame, pull_date: date) -> list[dict]:
    """Convert normalized Play Console install metrics into insert dictionaries."""
    rows = []
    for _, row in df.iterrows():
        rows.append(
            {
                "date": row["date"],
                "package_name": row["package_name"],
                "country": row["country"],
                "installers": int(row["installers"]),
                "uninstallers": int(row["uninstallers"]),
                "active_devices": int(row["active_devices"]),
                "pull_date": pull_date,
            }
        )
    return rows

def build_apple_install_rows(df: pd.DataFrame, pull_date: date) -> list[dict]:
    """Convert date-grain Apple install metrics into database rows."""
    return [
        {
            "date": row["date"],
            "first_time_downloads": int(row["first_time_downloads"]),
            "redownloads": int(row["redownloads"]),
            "total_downloads": int(row["total_downloads"]),
            "deletions": _optional_int(row.get("deletions")),
            "active_devices": _optional_int(row.get("active_devices")),
            "pull_date": pull_date,
        }
        for _, row in df.iterrows()
    ]

async def upsert_play_console_install_rows(session: AsyncSession, rows: list[dict]) -> None:
    """Upsert Google Play Console install metrics by date, package, and country."""
    if not rows:
        return

    columns_per_row = len(rows[0])
    for chunk in _iter_row_chunks(rows, columns_per_row):
        insert_stmt = sqlite_insert(PlayConsoleInstallMetrics).values(chunk)
        upsert_stmt = insert_stmt.on_conflict_do_update(
            index_elements=["date", "package_name", "country"],
            set_={
                "installers": insert_stmt.excluded.installers,
                "uninstallers": insert_stmt.excluded.uninstallers,
                "active_devices": insert_stmt.excluded.active_devices,
                "pull_date": insert_stmt.excluded.pull_date,
            },
        )
        await session.execute(upsert_stmt)

async def upsert_apple_install_rows(session: AsyncSession, rows: list[dict]) -> None:
    """Upsert App Store Connect install metrics by date."""
    if not rows:
        return

    columns_per_row = len(rows[0])
    for chunk in _iter_row_chunks(rows, columns_per_row):
        insert_stmt = sqlite_insert(AppleInstall).values(chunk)
        upsert_stmt = insert_stmt.on_conflict_do_update(
            index_elements=["date"],
            set_={
                "first_time_downloads": insert_stmt.excluded.first_time_downloads,
                "redownloads": insert_stmt.excluded.redownloads,
                "total_downloads": insert_stmt.excluded.total_downloads,
                "deletions": insert_stmt.excluded.deletions,
                "active_devices": insert_stmt.excluded.active_devices,
                "pull_date": insert_stmt.excluded.pull_date,
            },
        )
        await session.execute(upsert_stmt)

async def delete_play_console_install_rows_in_window(
    session: AsyncSession,
    *,
    window_start: date,
    window_end: date,
) -> int:
    """Delete Play Console install rows inside a reporting window."""
    result = await session.execute(
        delete(PlayConsoleInstallMetrics).where(PlayConsoleInstallMetrics.date.between(window_start, window_end))
    )
    return int(result.rowcount or 0)

async def delete_apple_install_rows_in_window(
    session: AsyncSession,
    *,
    window_start: date,
    window_end: date,
) -> int:
    """Delete Apple install rows inside a reporting window."""
    result = await session.execute(
        delete(AppleInstall).where(AppleInstall.date.between(window_start, window_end))
    )
    return int(result.rowcount or 0)
