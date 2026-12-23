"""Deposit row builders, upserts and window deletes."""

from __future__ import annotations

from datetime import date

import pandas as pd
from sqlalchemy import delete, func
from sqlalchemy.ext.asyncio import AsyncSession

from app.db.models.external_api import DataDepo, DataDepoBa, DataMsDeposit
from app.etl.load_common import _normalize_sql_value, _optional_int


def _optional_float(value):
    """Convert optional numeric value to float while preserving null-like inputs."""
    if value is None or pd.isna(value):
        return None
    return float(value)


def build_first_deposit_rows(df: pd.DataFrame, pull_date: date) -> list[dict]:
    """Convert normalized first-deposit rows into ``data_depo`` payload dicts.

    Args:
        df (pd.DataFrame): Normalized and validated first-deposit dataframe.
        pull_date (date): Date stamp recorded on each loaded row.

    Returns:
        list[dict]: Insert/upsert payload rows compatible with the
        ``data_depo`` SQLAlchemy model.
    """
    rows = []
    for _, row in df.iterrows():
        payload = {
            "user_id": int(row["user_id"]),
            "tanggal_regis": row["tanggal_regis"],
            "fullname": row.get("fullname") or None,
            "email": row["email"] or None,
            "phone": row.get("phone") or None,
            "user_status": row["user_status"] or None,
            "campaign_id": row["campaign_id"],
            "tag": row.get("tag") or None,
            "protection": _optional_int(row.get("protection")),
            "assign_date": row.get("assign_date") or None,
            "analyst": _optional_int(row.get("analyst")),
            "first_depo_date": row.get("first_depo_date") or None,
            "first_depo": float(row["first_depo"]),
            "time_to_closing": row.get("time_to_closing") or None,
            "nmi": _optional_float(row.get("nmi")),
            "lot": _optional_float(row.get("lot")),
            "cabang": row.get("cabang") or None,
            "pool": bool(row["pool"]) if pd.notna(row.get("pool")) else None,
            "pull_date": pull_date,
        }
        rows.append({key: _normalize_sql_value(value) for key, value in payload.items()})
    return rows


async def upsert_first_deposit_rows(
    session: AsyncSession, rows: list[dict], *,
    _ensure_campaign_rows_for_deposits, _iter_row_chunks, sqlite_insert, DataDepo,
) -> None:
    """Upsert first-deposit rows into ``data_depo`` using an idempotent key.

    The business key for this ETL is ``user_id + tanggal_regis + campaign_id``.
    Re-running the same window therefore updates existing records instead of
    creating duplicates, while still allowing revised values such as
    ``first_depo`` or ``user_status`` to overwrite older data.

    Args:
        session (AsyncSession): Active database session.
        rows (list[dict]): Prepared load payload generated from the normalized
            first-deposit dataframe.

    Returns:
        None: Writes rows into ``data_depo`` as a database side effect.
    """
    if not rows:
        return

    await _ensure_campaign_rows_for_deposits(
        session=session,
        campaign_ids={str(row["campaign_id"]).strip() or "-" for row in rows},
    )
    columns_per_row = len(rows[0])
    for chunk in _iter_row_chunks(rows, columns_per_row):
        insert_stmt = sqlite_insert(DataDepo).values(chunk)
        upsert_stmt = insert_stmt.on_conflict_do_update(
            index_elements=["user_id", "tanggal_regis", "campaign_id"],
            set_={
                "fullname": insert_stmt.excluded.fullname,
                "email": insert_stmt.excluded.email,
                "phone": insert_stmt.excluded.phone,
                "user_status": insert_stmt.excluded.user_status,
                "tag": insert_stmt.excluded.tag,
                "protection": insert_stmt.excluded.protection,
                "assign_date": insert_stmt.excluded.assign_date,
                "analyst": insert_stmt.excluded.analyst,
                "first_depo_date": insert_stmt.excluded.first_depo_date,
                "first_depo": insert_stmt.excluded.first_depo,
                "time_to_closing": insert_stmt.excluded.time_to_closing,
                "nmi": insert_stmt.excluded.nmi,
                "lot": insert_stmt.excluded.lot,
                "cabang": insert_stmt.excluded.cabang,
                "pool": insert_stmt.excluded.pool,
                "pull_date": insert_stmt.excluded.pull_date,
            },
        )
        await session.execute(upsert_stmt)


async def upsert_first_deposit_ba_rows(
    session: AsyncSession, rows: list[dict], *,
    _ensure_campaign_rows_for_deposits, _iter_row_chunks, sqlite_insert, DataDepoBa,
) -> None:
    """Upsert BA first-deposit rows into ``data_depo_ba``."""
    if not rows:
        return

    await _ensure_campaign_rows_for_deposits(
        session=session,
        campaign_ids={str(row["campaign_id"]).strip() or "-" for row in rows},
    )
    columns_per_row = len(rows[0])
    for chunk in _iter_row_chunks(rows, columns_per_row):
        insert_stmt = sqlite_insert(DataDepoBa).values(chunk)
        upsert_stmt = insert_stmt.on_conflict_do_update(
            index_elements=["user_id", "tanggal_regis", "campaign_id"],
            set_={
                "fullname": insert_stmt.excluded.fullname,
                "email": insert_stmt.excluded.email,
                "phone": insert_stmt.excluded.phone,
                "user_status": insert_stmt.excluded.user_status,
                "tag": insert_stmt.excluded.tag,
                "protection": insert_stmt.excluded.protection,
                "assign_date": insert_stmt.excluded.assign_date,
                "analyst": insert_stmt.excluded.analyst,
                "first_depo_date": insert_stmt.excluded.first_depo_date,
                "first_depo": insert_stmt.excluded.first_depo,
                "time_to_closing": insert_stmt.excluded.time_to_closing,
                "nmi": insert_stmt.excluded.nmi,
                "lot": insert_stmt.excluded.lot,
                "cabang": insert_stmt.excluded.cabang,
                "pool": insert_stmt.excluded.pool,
                "pull_date": insert_stmt.excluded.pull_date,
            },
        )
        await session.execute(upsert_stmt)


async def delete_first_deposit_rows_in_window(
    session: AsyncSession,
    *,
    window_start: date,
    window_end: date,
    app_source: bool = False,
) -> int:
    """Replace only the selected source's rows within the registration window."""
    app_tag = func.lower(func.trim(func.coalesce(DataDepo.tag, ""))).in_(
        ("google", "facebook", "off_facebook")
    )
    result = await session.execute(
        delete(DataDepo).where(
            DataDepo.tanggal_regis.between(window_start, window_end),
            app_tag if app_source else ~app_tag,
        )
    )
    return int(result.rowcount or 0)


async def delete_first_deposit_ba_rows_in_window(
    session: AsyncSession,
    *,
    window_start: date,
    window_end: date,
) -> int:
    """Delete BA first-deposit rows whose registration date falls in a window."""
    result = await session.execute(
        delete(DataDepoBa).where(DataDepoBa.tanggal_regis.between(window_start, window_end))
    )
    return int(result.rowcount or 0)


def build_ms_deposit_rows(df: pd.DataFrame, pull_date: date) -> list[dict]:
    """Convert normalized MS1 deposit/activity rows into load payload dicts."""
    rows = []
    for _, row in df.iterrows():
        payload = {
            "email": row["email"],
            "tag": row.get("tag") or None,
            "campaign_id": row["campaign_id"],
            "user_status": row["user_status"] or None,
            "first_depo": float(row["first_depo"]),
            "time_to_closing": row.get("time_to_closing") or None,
            "last_depo": row.get("last_depo") or None,
            "last_depo_amount": _optional_float(row.get("last_depo_amount")),
            "last_activity": row["last_activity"],
            "pull_date": pull_date,
        }
        rows.append({key: _normalize_sql_value(value) for key, value in payload.items()})
    return rows


async def upsert_ms_deposit_rows(
    session: AsyncSession, rows: list[dict], *,
    _ensure_campaign_rows_for_deposits, _iter_row_chunks, sqlite_insert, DataMsDeposit,
) -> None:
    """Upsert MS1 deposit/activity rows into ``data_ms_deposit``."""
    if not rows:
        return

    await _ensure_campaign_rows_for_deposits(
        session=session,
        campaign_ids={str(row["campaign_id"]).strip() or "-" for row in rows},
    )
    columns_per_row = len(rows[0])
    for chunk in _iter_row_chunks(rows, columns_per_row):
        insert_stmt = sqlite_insert(DataMsDeposit).values(chunk)
        upsert_stmt = insert_stmt.on_conflict_do_update(
            index_elements=["email", "last_activity", "campaign_id", "tag"],
            set_={
                "user_status": insert_stmt.excluded.user_status,
                "first_depo": insert_stmt.excluded.first_depo,
                "time_to_closing": insert_stmt.excluded.time_to_closing,
                "last_depo": insert_stmt.excluded.last_depo,
                "last_depo_amount": insert_stmt.excluded.last_depo_amount,
                "pull_date": insert_stmt.excluded.pull_date,
            },
        )
        await session.execute(upsert_stmt)


async def delete_ms_deposit_rows_in_window(
    session: AsyncSession,
    *,
    window_start: date,
    window_end: date,
) -> int:
    """Delete MS1 deposit rows whose last activity date falls in a window."""
    result = await session.execute(
        delete(DataMsDeposit).where(DataMsDeposit.last_activity.between(window_start, window_end))
    )
    return int(result.rowcount or 0)
