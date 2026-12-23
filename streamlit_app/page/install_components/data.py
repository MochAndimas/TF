"""Data preparation for Install analytics."""

import pandas as pd

from app.utils.period_comparison import growth_percentage as calculate_growth


def _daily_dataframe(rows: list[dict[str, object]]) -> pd.DataFrame:
    if not rows:
        return pd.DataFrame()
    df = pd.DataFrame(rows)
    df["date"] = pd.to_datetime(df["date"]).dt.date
    for column in ("installers", "uninstallers", "net_installs", "active_devices"):
        values = pd.to_numeric(df[column], errors="coerce")
        df[column] = values.astype(float) if column == "active_devices" else values.fillna(0).astype(int)
    return df.sort_values("date")


def _details_dataframe(rows: list[dict[str, object]]) -> pd.DataFrame:
    if not rows:
        return pd.DataFrame()
    df = pd.DataFrame(rows)
    df = df.rename(
        columns={
            "date": "Date",
            "installers": "Installers",
            "uninstallers": "Uninstallers",
            "net_installs": "Net Installs",
            "active_devices": "Active Devices",
            "churn_rate": "Churn Rate",
        }
    )
    columns = [
        "Date",
        "Installers",
        "Uninstallers",
        "Net Installs",
        "Active Devices",
        "Churn Rate",
    ]
    return df[[column for column in columns if column in df.columns]]


def _growth_percentage(current: float, previous: float) -> float:
    return calculate_growth(current, previous)


def _install_values(installers: int, uninstallers: int, active_devices: int) -> dict[str, float]:
    return {
        "installers": installers,
        "uninstallers": uninstallers,
        "net_installs": installers - uninstallers,
        "active_devices": active_devices,
        "churn_rate": round((uninstallers / installers) * 100, 2) if installers else 0.0,
    }


def _normalize_apple_data(apple: dict[str, object]) -> dict[str, object]:
    source_metrics = apple.get("metrics", {})

    def normalize_period(period: dict[str, object]) -> dict[str, object]:
        values = period.get("metrics", {})
        normalized = _install_values(
            int(values.get("total_downloads", 0)),
            int(values.get("deletions", 0)),
            int(values.get("active_devices", 0)),
        )
        return {**period, "metrics": normalized}

    current = normalize_period(source_metrics.get("current_period", {}))
    previous = normalize_period(source_metrics.get("previous_period", {}))
    growth = {
        key: _growth_percentage(float(current["metrics"][key]), float(previous["metrics"][key]))
        for key in current["metrics"]
    }
    daily = pd.DataFrame(apple.get("daily_rows", []))
    if not daily.empty:
        daily = daily.rename(columns={"total_downloads": "installers", "deletions": "uninstallers"})
        daily["net_installs"] = daily["installers"] - daily["uninstallers"]
        daily["churn_rate"] = daily.apply(
            lambda row: round((row["uninstallers"] / row["installers"]) * 100, 2) if row["installers"] else 0.0,
            axis=1,
        )
    rows = daily.to_dict(orient="records")
    return {
        "metrics": {"current_period": current, "previous_period": previous, "growth_percentage": growth},
        "all_time": {"installers": apple.get("all_time", {}).get("total_downloads", 0)},
        "daily_rows": rows,
        "details": rows,
    }


def _combine_install_data(play: dict[str, object], apple: dict[str, object]) -> dict[str, object]:
    normalized_apple = _normalize_apple_data(apple)

    def combined_period(period_key: str) -> dict[str, object]:
        play_period = play.get("metrics", {}).get(period_key, {})
        apple_period = normalized_apple.get("metrics", {}).get(period_key, {})
        play_values = play_period.get("metrics", {})
        apple_values = apple_period.get("metrics", {})
        metrics = _install_values(
            int(play_values.get("installers", 0)) + int(apple_values.get("installers", 0)),
            int(play_values.get("uninstallers", 0)) + int(apple_values.get("uninstallers", 0)),
            int(play_values.get("active_devices", 0)) + int(apple_values.get("active_devices", 0)),
        )
        return {**play_period, "metrics": metrics}

    current = combined_period("current_period")
    previous = combined_period("previous_period")
    growth = {
        key: _growth_percentage(float(current["metrics"][key]), float(previous["metrics"][key]))
        for key in current["metrics"]
    }
    frames = []
    for rows in (play.get("daily_rows", []), normalized_apple.get("daily_rows", [])):
        if rows:
            frames.append(pd.DataFrame(rows))
    if frames:
        daily = pd.concat(frames, ignore_index=True)
        daily = daily.groupby("date", as_index=False).agg(
            installers=("installers", "sum"),
            uninstallers=("uninstallers", "sum"),
            active_devices=("active_devices", "sum"),
        )
        # Combined active devices are available only when both platforms report.
        play_dates = {str(row["date"])[:10] for row in play.get("daily_rows", [])}
        apple_dates = {str(row["date"])[:10] for row in normalized_apple.get("daily_rows", [])}
        complete_dates = play_dates & apple_dates
        incomplete = ~daily["date"].astype(str).str[:10].isin(complete_dates)
        daily.loc[incomplete, "active_devices"] = float("nan")
        daily["net_installs"] = daily["installers"] - daily["uninstallers"]
        daily["churn_rate"] = daily.apply(
            lambda row: round((row["uninstallers"] / row["installers"]) * 100, 2) if row["installers"] else 0.0,
            axis=1,
        )
        rows = daily.sort_values("date").to_dict(orient="records")
    else:
        rows = []
    return {
        "metrics": {"current_period": current, "previous_period": previous, "growth_percentage": growth},
        "all_time": {
            "installers": int(play.get("all_time", {}).get("installers", 0))
            + int(normalized_apple.get("all_time", {}).get("installers", 0))
        },
        "daily_rows": rows,
        "details": rows,
    }


def _overview_platform_frame(play: dict[str, object], apple: dict[str, object]) -> pd.DataFrame:
    frames = []
    for platform, rows in (
        ("Google Play", play.get("daily_rows", [])),
        ("Apple App Store", _normalize_apple_data(apple).get("daily_rows", [])),
    ):
        if not rows:
            continue
        frame = pd.DataFrame(rows)
        frame["platform"] = platform
        frames.append(frame)
    if not frames:
        return pd.DataFrame(
            columns=["date", "platform", "installers", "uninstallers", "net_installs", "active_devices", "churn_rate"]
        )
    frame = pd.concat(frames, ignore_index=True)
    frame["date"] = pd.to_datetime(frame["date"]).dt.date
    for column in ("installers", "uninstallers", "net_installs", "active_devices"):
        frame[column] = pd.to_numeric(frame[column], errors="coerce").fillna(0).astype(int)
    frame["churn_rate"] = pd.to_numeric(frame["churn_rate"], errors="coerce").fillna(0.0)
    return frame.sort_values(["date", "platform"])
