"""Transformation utilities for external API pipelines."""

from __future__ import annotations

from datetime import date, datetime, timedelta

import numpy as np
import pandas as pd
from fastapi import HTTPException

from app.etl.transform_common import normalize_columns
from app.etl.install_transform import (  # noqa: F401 - preserve import paths
    _first_present_column, parse_play_console_install_dataframe, parse_apple_install_dataframe,
)

from app.etl.social_transform import (  # noqa: F401 - preserve import paths
    parse_instagram_insights_dataframe, parse_instagram_media_insights_dataframe,
    parse_facebook_page_insights_dataframe, parse_facebook_page_media_insights_dataframe,
    parse_tiktok_insights_dataframe, parse_tiktok_media_insights_dataframe,
    parse_youtube_daily_insight_dataframe, parse_youtube_media_insight_dataframe,
)

from app.etl.deposit_aggregate_transform import (  # noqa: F401 - preserve import paths
    ALL_DEPO_COLUMNS, FIRST_DEPO_COLUMNS,
    parse_all_depo_dataframe, parse_first_depo_dataframe,
)

from app.etl.subscription_transform import (  # noqa: F401 - preserve existing import paths
    ALL_SUBSCRIPTION_COLUMNS,
    FIRST_SUBS_COLUMNS,
    parse_all_subscription_dataframe,
    parse_first_subs_dataframe,
)


def normalize_date(value) -> date:
    """Convert date-like input into ``datetime.date``.

    Args:
        value: Date-like value from request payload (`date`, `datetime`, or
            parseable string).

    Returns:
        date: Normalized date value.

    Raises:
        ValueError: Raised when value is ``None``.
        pandas.errors.ParserError: Raised when string date parsing fails.
    """
    if value is None:
        raise ValueError("Date value is required.")
    if isinstance(value, datetime):
        return value.date()
    if hasattr(value, "year") and hasattr(value, "month") and hasattr(value, "day"):
        return value
    return pd.to_datetime(value, errors="raise").date()


def resolve_date_window(types: str, start_date, end_date) -> tuple[date, date]:
    """Resolve effective ETL date window based on update mode.

    Args:
        types (str): Update mode (`auto` or `manual`).
        start_date: User-provided manual start date.
        end_date: User-provided manual end date.

    Returns:
        tuple[date, date]: Inclusive target date window used by ETL pipeline.
            Automatic updates refresh the seven most recently completed days
            (H-7 through H-1) so late-arriving source data is reconciled.

    Raises:
        fastapi.HTTPException: Raised when mode is invalid or date window is invalid.
    """
    if types not in {"auto", "manual"}:
        raise HTTPException(400, "Invalid update type. Use 'auto' or 'manual'.")

    if types == "auto":
        yesterday = datetime.now().date() - timedelta(1)
        return yesterday - timedelta(days=6), yesterday

    target_start = normalize_date(start_date)
    target_end = normalize_date(end_date)
    if target_start > target_end:
        raise HTTPException(400, "start_date cannot be greater than end_date.")
    return target_start, target_end


def parse_ads_dataframe(raw_rows: list) -> pd.DataFrame:
    """Parse ads payload into normalized ads dataframe.

    Args:
        raw_rows (list): Raw values rows where first row is header and the rest
            are campaign daily metric rows.

    Returns:
        pd.DataFrame: Normalized ads dataframe with required business-key and
        metric columns in numeric/date dtypes.

    Raises:
        ValueError: Raised when required headers are missing.
    """
    if not raw_rows:
        return pd.DataFrame()

    if isinstance(raw_rows[0], dict):
        df = pd.DataFrame(raw_rows)
        df.columns = normalize_columns(list(df.columns))
    else:
        if len(raw_rows) < 2:
            return pd.DataFrame()
        headers = normalize_columns(raw_rows[0])
        df = pd.DataFrame(raw_rows[1:], columns=headers)
    required_columns = [
        "date",
        "campaign_id",
        "campaign_name",
        "ad_group",
        "ad_name",
        "cost",
        "impressions",
        "clicks",
        "leads",
    ]
    missing_columns = [column for column in required_columns if column not in df.columns]
    if missing_columns:
        raise ValueError(f"Missing columns in ads sheet: {missing_columns}")

    null_markers = {"null", "none", "nan", ""}
    object_columns = df.select_dtypes(include=["object"]).columns
    for column in object_columns:
        normalized = df[column].astype(str).str.strip().str.lower()
        df.loc[normalized.isin(null_markers), column] = None

    df["campaign_id"] = df["campaign_id"].where(df["campaign_id"].notna(), "-")
    df["cost"] = pd.to_numeric(df["cost"], errors="coerce").fillna(0)
    df["impressions"] = pd.to_numeric(df["impressions"], errors="coerce").fillna(0)
    df["clicks"] = pd.to_numeric(df["clicks"], errors="coerce").fillna(0)
    df["leads"] = pd.to_numeric(df["leads"], errors="coerce").fillna(0)
    df["date"] = pd.to_datetime(df["date"], errors="coerce").dt.date
    df["campaign_id"] = df["campaign_id"].astype(str)
    df["campaign_name"] = df["campaign_name"].astype(str)
    df["ad_group"] = df["ad_group"].astype(str)
    df["ad_name"] = df["ad_name"].astype(str)
    df["cost"] = df["cost"].astype(float)
    df["impressions"] = df["impressions"].astype(int)
    df["clicks"] = df["clicks"].astype(int)
    df["leads"] = df["leads"].astype(int)
    df = df[df["date"].notna()]
    return df


def dedupe_ads_dataframe(df: pd.DataFrame) -> tuple[pd.DataFrame, int]:
    """Drop duplicate ads business keys without metric aggregation.

    Keeps the last row for each business key:
    ``date, campaign_id, ad_group, ad_name``.
    """
    if df.empty:
        return df, 0

    deduped = df.drop_duplicates(
        subset=["date", "campaign_id", "ad_group", "ad_name"],
        keep="last",
    ).copy()
    dropped_count = len(df) - len(deduped)
    return deduped, dropped_count


def parse_ga4_dataframe(raw_rows: list[dict]) -> pd.DataFrame:
    """Parse GA4 report rows into normalized daily dataframe.

    Args:
        raw_rows (list[dict]): Raw rows returned by GA4 runReport extractor.

    Returns:
        pd.DataFrame: Aggregated dataframe at ``date + source`` grain with
        metric columns ``daily_active_users``, ``monthly_active_users``,
        and ``active_users``.

    Raises:
        ValueError: Raised when expected GA4 fields are missing.
    """
    if not raw_rows:
        return pd.DataFrame()

    df = pd.DataFrame(raw_rows)
    required_columns = [
        "date",
        "platform",
        "daily_active_users",
        "monthly_active_users",
        "active_users",
    ]
    missing_columns = [column for column in required_columns if column not in df.columns]
    if missing_columns:
        raise ValueError(f"Missing columns in GA4 payload: {missing_columns}")

    df["date"] = pd.to_datetime(df["date"], format="%Y%m%d", errors="coerce").dt.date
    df["platform"] = df["platform"].astype(str).str.strip().str.upper()
    df["source"] = np.where(df["platform"] == "WEB", "web", "app")
    df["daily_active_users"] = pd.to_numeric(df["daily_active_users"], errors="coerce").fillna(0).astype(int)
    df["monthly_active_users"] = pd.to_numeric(df["monthly_active_users"], errors="coerce").fillna(0).astype(int)
    df["active_users"] = pd.to_numeric(df["active_users"], errors="coerce").fillna(0).astype(int)
    df = df[df["date"].notna()]
    df = (
        df.groupby(["date", "source"], as_index=False)[
            ["daily_active_users", "monthly_active_users", "active_users"]
        ]
        .sum()
        .sort_values(["date", "source"])
    )
    return df


def parse_daily_register_dataframe(raw_rows: list) -> pd.DataFrame:
    """Parse raw registration rows into daily campaign registration totals."""
    if not raw_rows:
        return pd.DataFrame()
    if len(raw_rows) < 2:
        return pd.DataFrame()

    headers = normalize_columns(raw_rows[0])
    df = pd.DataFrame(raw_rows[1:], columns=headers)
    date_column = "tanggal_regis" if "tanggal_regis" in df.columns else "tgl_regis"
    campaign_column = "campaign_id" if "campaign_id" in df.columns else "campaignid"
    required_columns = [date_column, campaign_column, "id", "tag"]
    missing_columns = [column for column in required_columns if column not in df.columns]
    if missing_columns:
        raise ValueError(f"Missing columns in daily register sheet: {missing_columns}")

    allowed_tags = ("NUUAAON1", "NUBAAON1", "CP1")
    tag_values = df["tag"].fillna("").astype(str)
    df = df[tag_values.str.contains("|".join(allowed_tags), case=False, na=False)].copy()
    if df.empty:
        return pd.DataFrame(columns=["date", "campaign_id", "tag_name", "total_regis"])
    df["tag_name"] = df["tag"].astype(str).str.strip()

    parsed = pd.DataFrame(
        {
            "date": pd.to_datetime(df[date_column], errors="coerce").dt.date,
            "campaign_id": df[campaign_column].fillna("").astype(str).str.strip(),
            "tag_name": df["tag_name"],
            "id": df["id"].fillna("").astype(str).str.strip(),
        }
    )
    parsed["campaign_id"] = parsed["campaign_id"].replace({"": "-", "0": "-"})
    parsed = parsed[(parsed["date"].notna()) & (parsed["id"] != "")].copy()
    if parsed.empty:
        return pd.DataFrame(columns=["date", "campaign_id", "tag_name", "total_regis"])

    parsed = (
        parsed.groupby(["date", "campaign_id", "tag_name"], as_index=False)["id"]
        .nunique()
        .rename(columns={"id": "total_regis"})
        .sort_values(["date", "campaign_id", "tag_name"])
    )
    parsed["total_regis"] = parsed["total_regis"].astype(int)
    return parsed


def parse_regis_utm_daily_dataframe(raw_rows: list) -> pd.DataFrame:
    """Unpivot All Regis source-by-date rows into date/source/value totals."""
    columns = ["date", "source", "value"]
    if len(raw_rows) < 2:
        return pd.DataFrame(columns=columns)

    headers = normalize_columns(raw_rows[0])
    source_column = "sources" if "sources" in headers else "source" if "source" in headers else None
    if source_column is None:
        raise ValueError("Missing source column in Regis UTM sheet. Expected 'Sources'.")

    date_columns: dict[str, object] = {}
    for header in headers:
        parsed_date = pd.to_datetime(header, format="%d-%b-%Y", errors="coerce")
        if not pd.isna(parsed_date):
            date_columns[header] = parsed_date.date()
    if not date_columns:
        raise ValueError("No daily date columns found in Regis UTM sheet.")

    # Sheets Values API trims trailing blank cells per row. Pad each source row
    # back to the header width so sparse late-date values remain valid input.
    normalized_rows = [
        list(row[: len(headers)]) + [""] * max(0, len(headers) - len(row))
        for row in raw_rows[1:]
    ]
    df = pd.DataFrame(normalized_rows, columns=headers)
    long_df = df.melt(
        id_vars=[source_column],
        value_vars=list(date_columns),
        var_name="date_label",
        value_name="value",
    )
    parsed = pd.DataFrame(
        {
            "date": long_df["date_label"].map(date_columns),
            "source": (
                long_df[source_column].fillna("").astype(str).str.strip().str.lower().str.replace(r"\s+", " ", regex=True)
            ),
            "value": pd.to_numeric(
                long_df["value"].fillna("").astype(str).str.replace(",", "", regex=False),
                errors="coerce",
            ),
        }
    )
    parsed = parsed[(parsed["date"].notna()) & (parsed["source"] != "") & (parsed["value"].notna())].copy()
    if parsed.empty:
        return pd.DataFrame(columns=columns)

    parsed["value"] = parsed["value"].astype(int)
    return parsed.groupby(["date", "source"], as_index=False)["value"].sum().sort_values(["date", "source"])


def parse_first_deposit_dataframe(
    raw_rows: list[dict],
    *,
    tag_pattern: str = "CP1|NUUAAON",
) -> pd.DataFrame:
    """Parse raw first-deposit API payload into a load-ready dataframe.

    The upstream response is a list of JSON objects with mixed field naming and
    many records that are not useful for downstream reporting. This transformer:
    - maps source keys into project-standard column names,
    - parses registration timestamps into ``date`` objects,
    - normalizes blank campaign IDs into the placeholder ``"-"``,
    - coerces ``First Depo $`` into numeric form,
    - keeps only rows with valid registration dates and positive first deposits,
    - drops rows that do not have a usable user identifier.

    Args:
        raw_rows (list[dict]): Raw JSON rows fetched from the first-deposit API.

    Returns:
        pd.DataFrame: Normalized dataframe containing only rows that are valid
        for DQ checks and upsert into ``data_depo``.

    Raises:
        ValueError: Raised when the payload does not contain the expected source
        columns required by the ETL mapping.
    """
    if not raw_rows:
        return pd.DataFrame()

    df = pd.DataFrame(raw_rows)
    required_columns = ["id", "email", "tgl_regis", "campaignid", "Status\nNew / Existing", "First Depo $"]
    missing_columns = [column for column in required_columns if column not in df.columns]
    if missing_columns:
        raise ValueError(f"Missing columns in first deposit payload: {missing_columns}")

    def _optional_series(column_name: str) -> pd.Series:
        return df[column_name] if column_name in df.columns else pd.Series([None] * len(df), index=df.index)

    def _clean_string(series: pd.Series, *, lowercase: bool = False) -> pd.Series:
        cleaned = series.fillna("").astype(str).str.strip()
        cleaned = cleaned.replace({"": None, "-": None, "nan": None, "None": None})
        if lowercase:
            cleaned = cleaned.str.lower()
        return cleaned

    def _clean_date(series: pd.Series) -> pd.Series:
        parsed_dates = pd.to_datetime(series.replace({0: None, "0": None, "": None}), errors="coerce")
        if getattr(parsed_dates.dt, "tz", None) is not None:
            parsed_dates = parsed_dates.dt.tz_localize(None)
        # Spreadsheet zero-dates such as 1899-12-30 are placeholders, not real business dates.
        parsed_dates = parsed_dates.where(parsed_dates >= pd.Timestamp("1900-01-01"))
        return parsed_dates.dt.date

    def _clean_decimal(series: pd.Series) -> pd.Series:
        normalized = series.fillna("").astype(str).str.strip()
        normalized = normalized.str.replace(",", ".", regex=False)
        return pd.to_numeric(normalized, errors="coerce")

    parsed = pd.DataFrame(
        {
            "user_id": pd.to_numeric(df["id"], errors="coerce"),
            "fullname": _clean_string(_optional_series("fullname")),
            "email": _clean_string(df["email"], lowercase=True),
            "phone": _clean_string(_optional_series("phone")),
            "tanggal_regis": pd.to_datetime(df["tgl_regis"], errors="coerce").dt.date,
            "campaign_id": df["campaignid"].fillna("").astype(str).str.strip(),
            "tag": _clean_string(_optional_series("tag")),
            "protection": pd.to_numeric(_optional_series("protection"), errors="coerce"),
            "user_status": _clean_string(df["Status\nNew / Existing"]),
            "assign_date": _clean_date(_optional_series("Assign Date")),
            "analyst": pd.to_numeric(_optional_series("Analyst"), errors="coerce"),
            "first_depo_date": _clean_date(_optional_series("First Depo Date")),
            "first_depo": _clean_decimal(df["First Depo $"]),
            "time_to_closing": _clean_string(_optional_series("Time To Closing")),
            "nmi": pd.to_numeric(_optional_series("NMI"), errors="coerce"),
            "lot": pd.to_numeric(_optional_series("Lot"), errors="coerce"),
            "cabang": _clean_string(_optional_series("Cabang")),
            "pool": _optional_series("Pool"),
        }
    )
    parsed["campaign_id"] = parsed["campaign_id"].replace({"": "-", "0": "-"})
    parsed["first_depo"] = parsed["first_depo"].fillna(0.0).astype(float)
    parsed["protection"] = pd.to_numeric(parsed["protection"], errors="coerce").fillna(0).astype(int)
    parsed["analyst"] = pd.to_numeric(parsed["analyst"], errors="coerce")
    parsed["nmi"] = pd.to_numeric(parsed["nmi"], errors="coerce")
    parsed["lot"] = pd.to_numeric(parsed["lot"], errors="coerce")
    parsed["pool"] = parsed["pool"].where(parsed["pool"].notna(), None)
    parsed = parsed.loc[
        parsed["tanggal_regis"].notna()
        & (parsed["first_depo"] > 0)
        & parsed["tag"].fillna("").str.contains(tag_pattern, case=False, na=False, regex=True)
    ].copy()
    parsed = parsed.loc[parsed["user_id"].notna()].copy()
    if parsed.empty:
        return parsed

    parsed["user_id"] = parsed["user_id"].astype(int)
    parsed["analyst"] = parsed["analyst"].where(parsed["analyst"].notna(), None)
    parsed["nmi"] = parsed["nmi"].where(parsed["nmi"].notna(), None)
    parsed["lot"] = parsed["lot"].where(parsed["lot"].notna(), None)
    return parsed


def parse_app_first_deposit_dataframe(raw_rows: list[dict]) -> pd.DataFrame:
    """Map app attribution to deposit tags using an exact source allowlist."""
    if not raw_rows:
        return pd.DataFrame()
    required = {"source_name", "campaign_id"}
    missing = required.difference(pd.DataFrame(raw_rows).columns)
    if missing:
        raise ValueError(f"Missing app first deposit columns: {sorted(missing)}")
    mapped = [
        {**row, "tag": str(row.get("source_name") or "").strip().lower(),
         "campaignid": row.get("campaign_id")}
        for row in raw_rows
    ]
    return parse_first_deposit_dataframe(
        mapped, tag_pattern=r"^(?:google|facebook|off_facebook)$"
    )


def parse_first_deposit_ba_dataframe(raw_rows: list[dict]) -> pd.DataFrame:
    """Parse BA first-deposit rows into a load-ready dataframe."""
    return parse_first_deposit_dataframe(raw_rows, tag_pattern=r"^NUBAAON1$")


def parse_ms_deposit_dataframe(raw_rows: list[dict]) -> pd.DataFrame:
    """Parse raw MS1 deposit/activity payload into a load-ready dataframe."""
    if not raw_rows:
        return pd.DataFrame()

    df = pd.DataFrame(raw_rows)
    required_columns = [
        "email",
        "tag",
        "campaignid",
        "Status\nNew / Existing",
        "First Depo $",
        "Time To Closing",
        "Last Depo",
        "Last Depo Amount",
        "Last Activity",
    ]
    missing_columns = [column for column in required_columns if column not in df.columns]
    if missing_columns:
        raise ValueError(f"Missing columns in MS deposit payload: {missing_columns}")

    def _clean_string(series: pd.Series, *, lowercase: bool = False) -> pd.Series:
        cleaned = series.fillna("").astype(str).str.strip()
        cleaned = cleaned.replace({"": None, "-": None, "nan": None, "None": None})
        if lowercase:
            cleaned = cleaned.str.lower()
        return cleaned

    def _clean_date(series: pd.Series) -> pd.Series:
        parsed_dates = pd.to_datetime(series.replace({0: None, "0": None, "": None}), errors="coerce")
        if getattr(parsed_dates.dt, "tz", None) is not None:
            parsed_dates = parsed_dates.dt.tz_localize(None)
        parsed_dates = parsed_dates.where(parsed_dates >= pd.Timestamp("1900-01-01"))
        return parsed_dates.dt.date

    def _clean_decimal(series: pd.Series) -> pd.Series:
        normalized = series.fillna("").astype(str).str.strip()
        normalized = normalized.str.replace(",", ".", regex=False)
        return pd.to_numeric(normalized, errors="coerce")

    parsed = pd.DataFrame(
        {
            "email": _clean_string(df["email"], lowercase=True),
            "tag": _clean_string(df["tag"]),
            "campaign_id": df["campaignid"].fillna("").astype(str).str.strip(),
            "user_status": _clean_string(df["Status\nNew / Existing"]),
            "first_depo": _clean_decimal(df["First Depo $"]),
            "time_to_closing": _clean_string(df["Time To Closing"]),
            "last_depo": _clean_date(df["Last Depo"]),
            "last_depo_amount": _clean_decimal(df["Last Depo Amount"]),
            "last_activity": _clean_date(df["Last Activity"]),
        }
    )
    parsed["campaign_id"] = parsed["campaign_id"].replace({"": "-", "0": "-"})
    parsed["first_depo"] = parsed["first_depo"].fillna(0.0).astype(float)
    parsed["last_depo_amount"] = pd.to_numeric(parsed["last_depo_amount"], errors="coerce")
    parsed = parsed.loc[
        parsed["last_activity"].notna()
        & (parsed["first_depo"] >= 0)
        & parsed["tag"].fillna("").str.contains("MS1", case=False, na=False)
    ].copy()
    parsed = parsed.loc[parsed["email"].notna()].copy()
    return parsed


DATA_SOCMED_COLUMNS = {
    "tgl_regis": "tgl_regis",
    "id": "id",
    "fullname": "fullname",
    "utm_source": "utm_source",
    "utm_medium": "utm_medium",
    "tag": "tag",
    "status new/existing": "user_status",
    "first depo $": "first_depo",
    "time to closing": "time_to_closing",
    "first depo date": "first_depo_date",
}


def project_data_socmed_rows(raw_rows: list) -> list[dict]:
    """Select the requested fields before staging any sheet payload."""
    if not raw_rows:
        return []

    def normalize(value):
        return "".join(str(value).lower().split())

    mapping = {normalize(key): value for key, value in DATA_SOCMED_COLUMNS.items()}
    headers = [mapping.get(normalize(header)) for header in raw_rows[0]]
    selected = [header for header in headers if header is not None]
    if len(selected) != len(set(selected)):
        raise ValueError("DQ failed: Data Socmed has duplicate requested headers.")
    missing = set(DATA_SOCMED_COLUMNS.values()) - set(selected)
    if missing:
        raise ValueError(f"Missing columns in Data Socmed sheet: {sorted(missing)}")
    records = []
    for row in raw_rows[1:]:
        record = {key: row[index] if index < len(row) else None
                  for index, key in enumerate(headers) if key is not None}
        if any(value is not None and str(value).strip() for value in record.values()):
            records.append(record)
    return records


def parse_data_socmed_dataframe(raw_rows: list[dict]) -> pd.DataFrame:
    """Normalize registrations without filtering tags, status, or deposit amounts."""
    columns = list(DATA_SOCMED_COLUMNS.values())
    if not raw_rows:
        return pd.DataFrame(columns=columns)
    df = pd.DataFrame(raw_rows)
    missing = set(columns) - set(df.columns)
    if missing:
        raise ValueError(f"Missing columns in Data Socmed payload: {sorted(missing)}")
    df = df[columns].copy()
    allowed_sources = {"instagram", "youtube", "tiktok", "facebook"}
    source_names = df["utm_source"].fillna("").astype(str).str.strip().str.lower()
    df = df.loc[source_names.isin(allowed_sources)].copy()
    if df.empty:
        return pd.DataFrame(columns=columns)
    df["tgl_regis"] = pd.to_datetime(df["tgl_regis"], format="mixed", errors="coerce").dt.date
    if df["tgl_regis"].isna().any():
        raise ValueError("DQ failed: Data Socmed contains invalid registration dates.")
    deposit_dates = df["first_depo_date"].replace(r"^\s*$", None, regex=True).replace({0: None, "0": None})
    parsed_dates = pd.to_datetime(deposit_dates, format="mixed", errors="coerce")
    if (deposit_dates.notna() & parsed_dates.isna()).any():
        raise ValueError("DQ failed: Data Socmed contains invalid first deposit dates.")
    # Match the deposit pipelines: spreadsheet zero-dates mean no deposit date.
    parsed_dates = parsed_dates.where(parsed_dates >= pd.Timestamp("1900-01-01"))
    df["first_depo_date"] = parsed_dates.dt.date
    for column in set(columns) - {"tgl_regis", "first_depo", "first_depo_date"}:
        df[column] = df[column].map(lambda value: str(value).strip() if pd.notna(value) and str(value).strip() else None)
    amounts = df["first_depo"].replace(r"^\s*$", None, regex=True)
    numeric = pd.to_numeric(amounts, errors="coerce")
    if (amounts.notna() & numeric.isna()).any():
        raise ValueError("DQ failed: Data Socmed contains invalid first deposit amounts.")
    df["first_depo"] = numeric
    return df
