"""Shared ETL load helpers."""

import pandas as pd


def _optional_int(value):
    """Convert optional numeric value to int while preserving null-like inputs."""
    if value is None or pd.isna(value):
        return None
    return int(value)


def _normalize_sql_value(value):
    """Convert pandas/numpy null-like scalars into DB-safe Python values."""
    if value is None:
        return None
    if pd.isna(value):
        return None
    return value


SQLITE_MAX_VARIABLES = 999
SQLITE_VARIABLE_HEADROOM = 50


def _iter_row_chunks(rows: list[dict], columns_per_row: int):
    """Yield insert chunks sized to stay below SQLite bind-variable limit.

    Args:
        rows (list[dict]): Insert/upsert payload rows.
        columns_per_row (int): Number of columns per row payload.

    Yields:
        list[dict]: Chunked row slices sized for safe SQLite statements.
    """
    if not rows:
        return
    safe_limit = max(SQLITE_MAX_VARIABLES - SQLITE_VARIABLE_HEADROOM, columns_per_row)
    chunk_size = max(1, safe_limit // columns_per_row)
    for idx in range(0, len(rows), chunk_size):
        yield rows[idx : idx + chunk_size]


