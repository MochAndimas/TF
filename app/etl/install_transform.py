"""Transform Play Console and App Store install reports."""

from datetime import date

import pandas as pd

from app.etl.transform_common import normalize_columns


def _first_present_column(df: pd.DataFrame, aliases: list[str]) -> str | None:
    for alias in aliases:
        if alias in df.columns:
            return alias
    return None


def parse_play_console_install_dataframe(raw_rows: list[dict]) -> pd.DataFrame:
    """Parse Google Play Console overview install CSV rows into daily metrics."""
    if not raw_rows:
        return pd.DataFrame()

    df = pd.DataFrame(raw_rows)
    df.columns = normalize_columns(df.columns.tolist())
    if "source_object" in df.columns:
        source_object = df["source_object"].fillna("").astype(str).str.lower()
        overview_rows = df.loc[
            source_object.str.contains("/installs/", regex=False)
            & source_object.str.endswith("_overview.csv")
        ].copy()
        if not overview_rows.empty:
            df = overview_rows

    column_aliases = {
        "date": ["date"],
        "package_name": ["package_name", "package"],
        "country": ["country", "country/region", "country_region", "country_or_region"],
        "installers": [
            "installers",
            "install_events",
            "daily_user_installs",
            "user_installs",
            "daily_device_installs",
        ],
        "uninstallers": [
            "uninstallers",
            "uninstall_events",
            "daily_user_uninstalls",
            "user_uninstalls",
            "daily_device_uninstalls",
        ],
        "active_devices": [
            "active_devices",
            "active_device_installs",
            "current_device_installs",
        ],
    }
    resolved = {
        target: _first_present_column(df, aliases)
        for target, aliases in column_aliases.items()
    }
    required = ["date", "package_name"]
    missing_required = [column for column in required if resolved[column] is None]
    if missing_required:
        raise ValueError(f"Missing columns in Play Console report: {missing_required}")

    if resolved["country"] is None:
        country = pd.Series(["all"] * len(df), index=df.index)
    else:
        country = df[resolved["country"]].fillna("").astype(str).str.strip()
        if (country == "").all():
            country = pd.Series(["all"] * len(df), index=df.index)
        else:
            country = country.replace({"": "unknown"})

    parsed = pd.DataFrame(
        {
            "date": pd.to_datetime(df[resolved["date"]], errors="coerce").dt.date,
            "package_name": df[resolved["package_name"]].fillna("").astype(str).str.strip(),
            "country": country,
        }
    )
    for metric in (
        "installers",
        "uninstallers",
        "active_devices",
    ):
        source_column = resolved.get(metric)
        if source_column is None:
            parsed[metric] = 0
        else:
            parsed[metric] = (
                df[source_column]
                .astype(str)
                .str.replace(",", "", regex=False)
                .replace({"": "0", "nan": "0", "None": "0"})
            )
            parsed[metric] = pd.to_numeric(parsed[metric], errors="coerce").fillna(0).astype(int)

    parsed = parsed[(parsed["date"].notna()) & (parsed["package_name"] != "")].copy()
    if parsed.empty:
        return pd.DataFrame(
            columns=[
                "date",
                "package_name",
                "country",
                "installers",
                "uninstallers",
                "active_devices",
            ]
        )
    grouped = (
        parsed.groupby(["date", "package_name", "country"], as_index=False)[
            [
                "installers",
                "uninstallers",
                "active_devices",
            ]
        ]
        .sum()
        .sort_values(["date", "package_name", "country"])
    )
    return grouped


def parse_apple_install_dataframe(raw_rows: list[dict]) -> pd.DataFrame:
    """Aggregate App Store Connect reports to one row per event date."""
    metric_columns = [
        "first_time_downloads",
        "redownloads",
        "total_downloads",
        "deletions",
        "active_devices",
    ]
    if not raw_rows:
        return pd.DataFrame(columns=["date", *metric_columns])

    df = pd.DataFrame(raw_rows)
    df.columns = normalize_columns(df.columns.tolist())
    required_metadata = ["_apple_report", "_apple_processing_date", "date"]
    missing_metadata = [column for column in required_metadata if column not in df.columns]
    if missing_metadata:
        raise ValueError(f"Missing metadata in Apple analytics payload: {missing_metadata}")

    df["date"] = pd.to_datetime(df["date"], errors="coerce").dt.date
    df["_apple_processing_date"] = pd.to_datetime(
        df["_apple_processing_date"],
        errors="coerce",
    ).dt.date
    df = df[df["date"].notna() & df["_apple_processing_date"].notna()].copy()
    if df.empty:
        return pd.DataFrame(columns=["date", *metric_columns])

    latest = df.groupby(["_apple_report", "date"])["_apple_processing_date"].transform("max")
    df = df[df["_apple_processing_date"] == latest].copy()
    output: dict[date, dict[str, int | None]] = {}

    def daily_row(event_date: date) -> dict[str, int | None]:
        return output.setdefault(
            event_date,
            {
                "first_time_downloads": 0,
                "redownloads": 0,
                "total_downloads": 0,
                "deletions": None,
                "active_devices": None,
            },
        )

    downloads = df[df["_apple_report"] == "downloads"].copy()
    if not downloads.empty:
        missing = [
            column for column in ("download_type", "counts") if column not in downloads.columns
        ]
        if missing:
            raise ValueError(f"Missing columns in App Store Downloads report: {missing}")
        downloads["counts"] = pd.to_numeric(downloads["counts"], errors="coerce").fillna(0)
        for _, row in downloads.iterrows():
            download_type = str(row["download_type"]).strip().lower().replace("-", " ")
            target = daily_row(row["date"])
            if download_type == "first time download":
                target["first_time_downloads"] += int(row["counts"])
            elif download_type == "redownload":
                target["redownloads"] += int(row["counts"])

    installs = df[df["_apple_report"] == "installs"].copy()
    if not installs.empty:
        missing = [column for column in ("event", "counts") if column not in installs.columns]
        if missing:
            raise ValueError(
                f"Missing columns in App Store Installations and Deletions report: {missing}"
            )
        installs["counts"] = pd.to_numeric(installs["counts"], errors="coerce").fillna(0)
        for _, row in installs.iterrows():
            event = str(row["event"]).strip().lower()
            target = daily_row(row["date"])
            if event == "delete":
                target["deletions"] = int(target["deletions"] or 0) + int(row["counts"])

    sessions = df[df["_apple_report"] == "sessions"].copy()
    if not sessions.empty:
        if "unique_devices" not in sessions.columns:
            raise ValueError("Missing Unique Devices column in App Sessions report.")
        sessions["unique_devices"] = pd.to_numeric(
            sessions["unique_devices"],
            errors="coerce",
        ).fillna(0)
        for event_date, group in sessions.groupby("date"):
            daily_row(event_date)["active_devices"] = int(group["unique_devices"].sum())

    rows = []
    for event_date, metrics in sorted(output.items()):
        metrics["total_downloads"] = (
            metrics["first_time_downloads"] + metrics["redownloads"]
        )
        rows.append({"date": event_date, **metrics})
    return pd.DataFrame(rows, columns=["date", *metric_columns])


