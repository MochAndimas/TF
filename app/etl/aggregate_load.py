"""Builders and upserts for daily aggregate data."""

from __future__ import annotations

from datetime import date

import pandas as pd
from sqlalchemy.dialects.sqlite import insert as sqlite_insert
from sqlalchemy.ext.asyncio import AsyncSession

from app.db.models.external_api import AllDepo, FirstDepo, AllSubscription, FirstSubs, DataSocmed
from app.etl.load_common import _iter_row_chunks, _normalize_sql_value


def _build_deposit_aggregate_rows(df: pd.DataFrame, pull_date: date) -> list[dict]:
    """Convert aggregate deposit values into database payload rows."""
    rows = df.to_dict("records")
    for row in rows:
        for column in row:
            if column.endswith("_qty"):
                row[column] = int(row[column])
            elif column.endswith("_amount"):
                row[column] = float(row[column])
        row["pull_date"] = pull_date
    return rows


def build_all_depo_rows(df: pd.DataFrame, pull_date: date) -> list[dict]:
    return _build_deposit_aggregate_rows(df, pull_date)


async def _upsert_daily_aggregate_rows(session: AsyncSession, rows: list[dict], model_cls) -> None:
    """Upsert date-keyed aggregate rows without committing the transaction."""
    if not rows:
        return
    for chunk in _iter_row_chunks(rows, len(rows[0])):
        stmt = sqlite_insert(model_cls).values(chunk)
        await session.execute(stmt.on_conflict_do_update(
            index_elements=["date"],
            set_={column: getattr(stmt.excluded, column) for column in rows[0] if column != "date"},
        ))


async def upsert_all_depo_rows(session: AsyncSession, rows: list[dict]) -> None:
    await _upsert_daily_aggregate_rows(session, rows, AllDepo)


def build_first_depo_rows(df: pd.DataFrame, pull_date: date) -> list[dict]:
    return _build_deposit_aggregate_rows(df, pull_date)


async def upsert_first_depo_rows(session: AsyncSession, rows: list[dict]) -> None:
    await _upsert_daily_aggregate_rows(session, rows, FirstDepo)


def build_all_subscription_rows(df: pd.DataFrame, pull_date: date) -> list[dict]:
    rows = df.to_dict("records")
    for row in rows:
        for column in row:
            if column.endswith("_qty") or column.endswith("_subscribers"):
                row[column] = int(row[column])
            elif column.endswith("_amount"):
                row[column] = float(row[column])
        row["pull_date"] = pull_date
    return rows


async def upsert_all_subscription_rows(session: AsyncSession, rows: list[dict]) -> None:
    await _upsert_daily_aggregate_rows(session, rows, AllSubscription)


def build_first_subs_rows(df: pd.DataFrame, pull_date: date) -> list[dict]:
    rows = df.to_dict("records")
    for row in rows:
        for column in row:
            if column.endswith("_qty") or column.endswith("_users"):
                row[column] = int(row[column])
            elif column.endswith("_amount"):
                row[column] = float(row[column])
        row["pull_date"] = pull_date
    return rows


async def upsert_first_subs_rows(session: AsyncSession, rows: list[dict]) -> None:
    await _upsert_daily_aggregate_rows(session, rows, FirstSubs)


def build_data_socmed_rows(df: pd.DataFrame, pull_date: date) -> list[dict]:
    """Keep the final table limited to the requested fields."""
    return [{key: _normalize_sql_value(value) for key, value in row.items()}
            for row in df.to_dict(orient="records")]


async def upsert_data_socmed_rows(session: AsyncSession, rows: list[dict]) -> None:
    if not rows:
        return
    for chunk in _iter_row_chunks(rows, len(rows[0])):
        statement = sqlite_insert(DataSocmed).values(chunk)
        await session.execute(statement.on_conflict_do_update(
            index_elements=["tgl_regis", "id"],
            set_={key: getattr(statement.excluded, key)
                  for key in rows[0] if key not in {"tgl_regis", "id"}},
        ))
