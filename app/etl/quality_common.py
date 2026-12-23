"""Shared ETL data-quality helpers."""

import pandas as pd


MIN_HISTORICAL_DATE = pd.Timestamp("2020-01-01").date()


def _duplicate_ratio(df: pd.DataFrame, keys: list[str]) -> float:
    """Compute duplicate ratio for a dataframe business-key definition.

    Args:
        df (pd.DataFrame): Dataframe to evaluate.
        keys (list[str]): Column set used as uniqueness key.

    Returns:
        float: Duplicate-row ratio in range ``0.0`` to ``1.0``.
    """
    if df.empty:
        return 0.0
    duplicate_count = int(df.duplicated(subset=keys, keep=False).sum())
    return duplicate_count / len(df)


