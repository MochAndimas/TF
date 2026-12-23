"""Google Play Console install analytics payload builders."""

from __future__ import annotations

from app.utils.period_comparison import previous_period_range, growth_percentage as calculate_growth

from datetime import date, timedelta

import pandas as pd
from sqlalchemy import func, select
from sqlalchemy.ext.asyncio import AsyncSession

from app.api.v1.functions.install_repository import (  # noqa: F401 - preserve import paths
    _read_rows, _filter_options, _all_time_installers, _read_apple_rows, _all_time_apple_downloads,
)

from app.db.models.external_api import AppleInstall, PlayConsoleInstallMetrics


def _growth_percentage(current_value: float, previous_value: float) -> float:
    return calculate_growth(current_value, previous_value)


def _previous_period_range(start_date: date, end_date: date) -> tuple[date, date]:
    return previous_period_range(start_date, end_date)


def _normal_filter(value: str | None) -> str | None:
    normalized = (value or "").strip()
    if not normalized or normalized.lower() == "all":
        return None
    return normalized












def _apple_metric_values(df: pd.DataFrame) -> dict[str, int]:
    if df.empty:
        return {"total_downloads": 0, "deletions": 0, "active_devices": 0}
    ordered = df.sort_values("date")
    return {
        "total_downloads": int(ordered["total_downloads"].sum()),
        "deletions": int(ordered["deletions"].sum()),
        "active_devices": int(ordered.iloc[-1]["active_devices"]),
    }


def _apple_payload(
    current_df: pd.DataFrame,
    previous_df: pd.DataFrame,
    *,
    start_date: date,
    end_date: date,
    previous_start: date,
    previous_end: date,
    all_time_downloads: int,
) -> dict[str, object]:
    current = _apple_metric_values(current_df)
    previous = _apple_metric_values(previous_df)
    growth = {
        key: _growth_percentage(float(current[key]), float(previous[key]))
        for key in current
    }
    daily = current_df.copy()
    if not daily.empty:
        daily["date"] = daily["date"].astype(str)
    return {
        "metrics": {
            "current_period": {"from_date": start_date.isoformat(), "to_date": end_date.isoformat(), "metrics": current},
            "previous_period": {"from_date": previous_start.isoformat(), "to_date": previous_end.isoformat(), "metrics": previous},
            "growth_percentage": growth,
        },
        "daily_rows": daily.to_dict(orient="records"),
        "details": daily.to_dict(orient="records"),
        "all_time": {"total_downloads": all_time_downloads},
    }


def _metric_summary(
    current_df: pd.DataFrame,
    previous_df: pd.DataFrame,
    *,
    start_date: date,
    end_date: date,
    previous_start: date,
    previous_end: date,
) -> dict[str, object]:
    metric_keys = ["installers", "uninstallers", "net_installs", "active_devices", "churn_rate"]

    def values(df: pd.DataFrame) -> dict[str, float]:
        installers = int(df["installers"].sum()) if not df.empty else 0
        uninstallers = int(df["uninstallers"].sum()) if not df.empty else 0
        active_devices = 0
        if not df.empty:
            daily_devices = (
                df.groupby("date", as_index=False)
                .agg(active_devices=("active_devices", "sum"))
                .sort_values("date")
            )
            active_devices = int(daily_devices.iloc[-1]["active_devices"]) if not daily_devices.empty else 0
        churn_rate = round((uninstallers / installers) * 100, 2) if installers else 0.0
        return {
            "installers": installers,
            "uninstallers": uninstallers,
            "net_installs": installers - uninstallers,
            "active_devices": active_devices,
            "churn_rate": churn_rate,
        }

    current = values(current_df)
    previous = values(previous_df)
    growth = {
        key: _growth_percentage(float(current[key]), float(previous[key]))
        for key in metric_keys
    }
    return {
        "current_period": {"from_date": start_date.isoformat(), "to_date": end_date.isoformat(), "metrics": current},
        "previous_period": {"from_date": previous_start.isoformat(), "to_date": previous_end.isoformat(), "metrics": previous},
        "growth_percentage": growth,
    }


def _daily_rows(df: pd.DataFrame) -> list[dict[str, object]]:
    if df.empty:
        return []
    grouped = (
        df.groupby("date", as_index=False)
        .agg(
            installers=("installers", "sum"),
            uninstallers=("uninstallers", "sum"),
            active_devices=("active_devices", "sum"),
        )
        .sort_values("date")
    )
    grouped["net_installs"] = grouped["installers"] - grouped["uninstallers"]
    grouped["date"] = grouped["date"].astype(str)
    return grouped.to_dict(orient="records")


def _dimension_rows(df: pd.DataFrame, dimension: str) -> list[dict[str, object]]:
    if df.empty:
        return []
    grouped = (
        df.groupby(dimension, as_index=False)
        .agg(
            installers=("installers", "sum"),
            uninstallers=("uninstallers", "sum"),
            active_devices=("active_devices", "max"),
        )
        .sort_values("installers", ascending=False)
    )
    grouped["net_installs"] = grouped["installers"] - grouped["uninstallers"]
    total_installers = float(grouped["installers"].sum())
    grouped["share_pct"] = grouped["installers"].apply(
        lambda value: round((float(value) / total_installers) * 100, 2) if total_installers else 0.0
    )
    return grouped.to_dict(orient="records")


def _detail_rows(df: pd.DataFrame) -> list[dict[str, object]]:
    if df.empty:
        return []
    grouped = (
        df.groupby("date", as_index=False)
        .agg(
            installers=("installers", "sum"),
            uninstallers=("uninstallers", "sum"),
            active_devices=("active_devices", "sum"),
        )
        .sort_values("date")
    )
    grouped["net_installs"] = grouped["installers"] - grouped["uninstallers"]
    grouped["churn_rate"] = grouped.apply(
        lambda row: round((float(row["uninstallers"]) / float(row["installers"])) * 100, 2)
        if float(row["installers"])
        else 0.0,
        axis=1,
    )
    grouped["date"] = grouped["date"].astype(str)
    return grouped.to_dict(orient="records")


async def fetch_install_analytics_payload(
    session: AsyncSession,
    *,
    start_date: date,
    end_date: date,
    package_name: str | None = None,
    country: str | None = None,
) -> dict[str, object]:
    """Build Google Play Console install analytics payload."""
    selected_package = _normal_filter(package_name)
    selected_country = _normal_filter(country)
    previous_start, previous_end = _previous_period_range(start_date, end_date)
    current_df = await _read_rows(
        session=session,
        start_date=start_date,
        end_date=end_date,
        package_name=selected_package,
        country=selected_country,
    )
    previous_df = await _read_rows(
        session=session,
        start_date=previous_start,
        end_date=previous_end,
        package_name=selected_package,
        country=selected_country,
    )
    apple_current_df = await _read_apple_rows(
        session=session,
        start_date=start_date,
        end_date=end_date,
    )
    apple_previous_df = await _read_apple_rows(
        session=session,
        start_date=previous_start,
        end_date=previous_end,
    )
    return {
        "start_date": start_date.isoformat(),
        "end_date": end_date.isoformat(),
        "filters": {
            "package_name": selected_package or "all",
            "country": selected_country or "all",
            **await _filter_options(session=session, start_date=start_date, end_date=end_date),
        },
        "metrics": _metric_summary(
            current_df,
            previous_df,
            start_date=start_date,
            end_date=end_date,
            previous_start=previous_start,
            previous_end=previous_end,
        ),
        "all_time": {
            "installers": await _all_time_installers(
                session=session,
                package_name=selected_package,
                country=selected_country,
            )
        },
        "daily_rows": _daily_rows(current_df),
        "package_rows": _dimension_rows(current_df, "package_name"),
        "country_rows": _dimension_rows(current_df, "country"),
        "details": _detail_rows(current_df),
        "apple": _apple_payload(
            apple_current_df,
            apple_previous_df,
            start_date=start_date,
            end_date=end_date,
            previous_start=previous_start,
            previous_end=previous_end,
            all_time_downloads=await _all_time_apple_downloads(session),
        ),
    }
