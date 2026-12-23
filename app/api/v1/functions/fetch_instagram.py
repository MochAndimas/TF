"""Instagram analytics payload builders."""

from __future__ import annotations

from datetime import date
import re

import pandas as pd
from sqlalchemy import select
from sqlalchemy.ext.asyncio import AsyncSession

from app.api.v1.functions.socmed_summary import media_summary_with_growth
from app.api.v1.functions.instagram_repository import (
    _empty_instagram_frame,
    _empty_instagram_media_frame,
    _read_instagram_rows,
    _read_instagram_media_rows,
)
from app.api.v1.functions.instagram_payloads import (
    _weighted_average,
    _latest_non_zero,
    _summary_payload,
    _daily_rows_payload,
    _media_summary_payload,
    _media_daily_rows_payload,
    _media_rows_payload,
)
from app.utils.period_comparison import previous_period_range, growth_percentage
from app.api.v1.functions.fetch_socmed_revenue import RevenueComparison, fetch_socmed_revenue

from app.db.models.external_api import InstagramInsights, InstagramMediaInsights

from app.api.v1.functions.instagram_content import (  # noqa: F401 - preserve import paths
    HASHTAG_PATTERN, _safe_percentage, _extract_hashtags, _hashtag_rows_payload,
    _best_time_empty_payload, _best_time_rows_payload,
)


def _growth_percentage(current_value: float, previous_value: float) -> float:
    return growth_percentage(current_value, previous_value)


async def fetch_instagram_analytics_payload(
    session: AsyncSession,
    *,
    start_date: date,
    end_date: date,
    revenue_comparison: RevenueComparison = "previous_period",
) -> dict[str, object]:
    """Build Instagram analytics payload for the dashboard page."""
    df = await _read_instagram_rows(
        session=session,
        start_date=start_date,
        end_date=end_date,
    )
    media_df = await _read_instagram_media_rows(
        session=session,
        start_date=start_date,
        end_date=end_date,
    )
    previous_start, previous_end = previous_period_range(
        start_date, end_date, revenue_comparison if revenue_comparison != "previous_period" else None)
    previous_df = await _read_instagram_rows(session=session, start_date=previous_start, end_date=previous_end)
    previous_media_df = await _read_instagram_media_rows(session=session, start_date=previous_start, end_date=previous_end)
    media_summary = media_summary_with_growth(
        _media_summary_payload(media_df), _media_summary_payload(previous_media_df),
        start_date=start_date, end_date=end_date, previous_start=previous_start, previous_end=previous_end,
    )
    current_metrics = _summary_payload(df)["current_period"]["metrics"]
    previous_metrics = _summary_payload(previous_df)["current_period"]["metrics"]
    account_metrics = {
        "current_period": {"start_date": start_date.isoformat(), "end_date": end_date.isoformat(), "metrics": current_metrics},
        "previous_period": {"start_date": previous_start.isoformat(), "end_date": previous_end.isoformat(), "metrics": previous_metrics},
        "growth_percentage": {key: growth_percentage(float(value), float(previous_metrics[key]))
                              for key, value in current_metrics.items()},
    }
    return {
        "revenue": await fetch_socmed_revenue(session, source="instagram", start_date=start_date, end_date=end_date, comparison=revenue_comparison),
        "start_date": start_date.isoformat(),
        "end_date": end_date.isoformat(),
        "metrics": account_metrics,
        "daily_rows": _daily_rows_payload(df),
        "media_summary": media_summary,
        "media_daily_rows": _media_daily_rows_payload(media_df),
        "media_rows": _media_rows_payload(media_df),
        "hashtag_rows": _hashtag_rows_payload(media_df),
        "best_time": _best_time_rows_payload(media_df),
    }
