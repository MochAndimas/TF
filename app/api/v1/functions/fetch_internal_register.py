"""Internal register analytics payload builders."""

from __future__ import annotations

import asyncio
import json
from app.utils.period_comparison import previous_period_range, growth_percentage as calculate_growth

from datetime import date, timedelta

import pandas as pd
import plotly.graph_objects as go
import plotly.utils
from sqlalchemy import func, select
from sqlalchemy.ext.asyncio import AsyncSession

from app.api.v1.functions.activity_chart_payload import (  # noqa: F401 - preserve import paths
    _serialize_figure, _date_labels, _figure_payload,
)

from app.api.v1.functions.internal_register_charts import (  # noqa: F401 - preserve import paths
    _empty_figure, _daily_trend_chart, _source_mix_chart, _cumulative_trend_chart,
    _campaign_heatmap_chart, _type_mix_chart, _tag_mix_chart, _top_campaign_chart,
)

from app.db.models.external_api import Campaign, DailyRegister

SOURCE_OPTIONS = {
    "all": None,
    "google": "google_ads",
    "facebook": "facebook_ads",
    "tiktok": "tiktok_ads",
}


def _empty_register_frame() -> pd.DataFrame:
    return pd.DataFrame(
        columns=[
            "date",
            "campaign_id",
            "campaign_name",
            "ad_source",
            "ad_type",
            "tag_name",
            "total_regis",
        ]
    )


async def _read_internal_register_rows(
    session: AsyncSession,
    *,
    start_date: date,
    end_date: date,
    source: str,
) -> pd.DataFrame:
    source_key = source.strip().lower()
    if source_key not in SOURCE_OPTIONS:
        supported = ", ".join(sorted(SOURCE_OPTIONS))
        raise ValueError(f"Unsupported register source '{source}'. Supported sources: {supported}.")

    query = (
        select(
            DailyRegister.date.label("date"),
            DailyRegister.campaign_id.label("campaign_id"),
            Campaign.campaign_name.label("campaign_name"),
            Campaign.ad_source.label("ad_source"),
            Campaign.ad_type.label("ad_type"),
            DailyRegister.tag_name.label("tag_name"),
            func.sum(DailyRegister.total_regis).label("total_regis"),
        )
        .join(DailyRegister.campaign)
        .where(DailyRegister.date.between(start_date, end_date))
        .group_by(
            DailyRegister.date,
            DailyRegister.campaign_id,
            DailyRegister.tag_name,
            Campaign.campaign_name,
            Campaign.ad_source,
            Campaign.ad_type,
        )
    )
    source_value = SOURCE_OPTIONS[source_key]
    if source_value:
        query = query.where(Campaign.ad_source == source_value)

    result = await session.execute(query)
    rows = result.fetchall()
    if not rows:
        return _empty_register_frame()

    df = pd.DataFrame(rows)
    df["date"] = pd.to_datetime(df["date"]).dt.date
    df["campaign_id"] = df["campaign_id"].astype(str)
    df["campaign_name"] = df["campaign_name"].fillna("Unknown Campaign")
    df["ad_source"] = df["ad_source"].fillna("unknown")
    df["ad_type"] = df["ad_type"].fillna("unknown")
    df["tag_name"] = df["tag_name"].fillna("Unknown").replace("", "Unknown")
    df["total_regis"] = pd.to_numeric(df["total_regis"], errors="coerce").fillna(0).astype(int)
    return df
























def _single_period_metrics(df: pd.DataFrame, start_date: date, end_date: date) -> dict[str, object]:
    if df.empty:
        return {
            "total_register": 0,
            "avg_daily_register": 0.0,
            "active_campaigns": 0,
            "active_sources": 0,
            "peak_day": None,
            "peak_day_register": 0,
        }

    total = int(df["total_regis"].sum())
    days = max((end_date - start_date).days + 1, 1)
    daily = df.groupby("date", as_index=False)["total_regis"].sum().sort_values("total_regis", ascending=False)
    peak = daily.iloc[0]
    return {
        "total_register": total,
        "avg_daily_register": round(total / days, 2),
        "active_campaigns": int(df["campaign_id"].nunique()),
        "active_sources": int(df["ad_source"].nunique()),
        "peak_day": peak["date"].isoformat(),
        "peak_day_register": int(peak["total_regis"]),
    }


def _growth_percentage(current_value: float, previous_value: float) -> float:
    return calculate_growth(current_value, previous_value)


def _metric_payload(
    current_df: pd.DataFrame,
    previous_df: pd.DataFrame,
    *,
    start_date: date,
    end_date: date,
    previous_start: date,
    previous_end: date,
) -> dict[str, object]:
    current_metrics = _single_period_metrics(current_df, start_date, end_date)
    previous_metrics = _single_period_metrics(previous_df, previous_start, previous_end)
    growth_keys = (
        "total_register",
        "avg_daily_register",
        "active_campaigns",
        "active_sources",
        "peak_day_register",
    )
    growth = {
        key: _growth_percentage(float(current_metrics.get(key) or 0), float(previous_metrics.get(key) or 0))
        for key in growth_keys
    }
    return {
        "current_period": {
            "from_date": start_date.isoformat(),
            "to_date": end_date.isoformat(),
            "metrics": current_metrics,
        },
        "previous_period": {
            "from_date": previous_start.isoformat(),
            "to_date": previous_end.isoformat(),
            "metrics": previous_metrics,
        },
        "growth_percentage": growth,
    }


async def _details_table(df: pd.DataFrame) -> list[dict[str, object]]:
    if df.empty:
        return []
    total = float(df["total_regis"].sum()) or 1.0
    grouped = (
        df.groupby(["campaign_id", "campaign_name", "ad_source", "ad_type"], as_index=False)
        .agg(total_register=("total_regis", "sum"), active_days=("date", "nunique"), first_date=("date", "min"), last_date=("date", "max"))
        .sort_values("total_register", ascending=False)
    )
    grouped["avg_daily_register"] = grouped.apply(lambda row: round(float(row["total_register"]) / float(row["active_days"]), 2) if float(row["active_days"]) else 0.0, axis=1)
    grouped["share_pct"] = grouped["total_register"].apply(lambda value: round((float(value) / total) * 100, 2))
    grouped["first_date"] = pd.to_datetime(grouped["first_date"]).dt.date.astype(str)
    grouped["last_date"] = pd.to_datetime(grouped["last_date"]).dt.date.astype(str)
    return await asyncio.to_thread(lambda: grouped.to_dict(orient="records"))


async def fetch_internal_register_payload(
    session: AsyncSession,
    *,
    start_date: date,
    end_date: date,
    source: str = "all",
) -> dict[str, object]:
    """Build complete internal-register analytics payload."""
    previous_start, previous_end = previous_period_range(start_date, end_date)
    df = await _read_internal_register_rows(
        session=session,
        start_date=start_date,
        end_date=end_date,
        source=source,
    )
    previous_df = await _read_internal_register_rows(
        session=session,
        start_date=previous_start,
        end_date=previous_end,
        source=source,
    )
    daily_chart, cumulative_chart, source_chart, type_chart, tag_chart, top_campaign_chart, heatmap_chart, details = await asyncio.gather(
        _daily_trend_chart(df),
        _cumulative_trend_chart(df),
        _source_mix_chart(df),
        _type_mix_chart(df),
        _tag_mix_chart(df),
        _top_campaign_chart(df),
        _campaign_heatmap_chart(df),
        _details_table(df),
    )
    return {
        "source": source.strip().lower(),
        "from_date": start_date.isoformat(),
        "to_date": end_date.isoformat(),
        "metrics": _metric_payload(
            df,
            previous_df,
            start_date=start_date,
            end_date=end_date,
            previous_start=previous_start,
            previous_end=previous_end,
        ),
        "charts": {
            "daily_trend": daily_chart,
            "cumulative_trend": cumulative_chart,
            "source_mix": source_chart,
            "type_mix": type_chart,
            "tag_mix": tag_chart,
            "top_campaigns": top_campaign_chart,
            "campaign_heatmap": heatmap_chart,
        },
        "details": details,
    }
