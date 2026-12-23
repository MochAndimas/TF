"""Transform subscription sheet data into normalized daily records."""

import pandas as pd


ALL_SUBSCRIPTION_COLUMNS = {
    "Tanggal": "date",
    "Total Subscription (Qty)": "total_subscription_qty",
    "Total Subscription (Amount)": "total_subscription_amount",
    "New Subscription (Qty)": "new_subscription_qty",
    "New Subscription (Amount)": "new_subscription_amount",
    "Total Subscribers": "unique_subscribers",
}


def _parse_subscription_dataframe(
    raw_rows: list, column_map: dict, label: str, aliases: dict | None = None,
) -> pd.DataFrame:
    """Map subscription rows using the source's header contract."""
    columns = list(column_map.values())
    if not raw_rows:
        return pd.DataFrame(columns=columns)

    def normalize(header):
        return " ".join(str(header).lower().split())

    mapping = {normalize(header): column for header, column in column_map.items()}
    if aliases:
        mapping.update({normalize(header): column for header, column in aliases.items()})
    headers = [mapping.get(normalize(header), normalize(header)) for header in raw_rows[0]]
    if len(headers) != len(set(headers)):
        raise ValueError(f"DQ failed: {label} has duplicate headers.")
    missing = set(columns) - set(headers)
    if missing:
        raise ValueError(f"Missing columns in {label} sheet: {sorted(missing)}")
    rows = []
    for row in raw_rows[1:]:
        if not any(str(value).strip() for value in row):
            continue
        if len(row) > len(headers):
            raise ValueError(f"DQ failed: {label} row exceeds header width.")
        rows.append(list(row) + [None] * (len(headers) - len(row)))
    df = pd.DataFrame(rows, columns=headers)
    df = df[columns].copy()
    df["date"] = pd.to_datetime(df["date"], format="%Y-%m-%d", errors="coerce").dt.date
    if df["date"].isna().any():
        raise ValueError(f"DQ failed: {label} contains invalid dates.")
    for column in columns[1:]:
        values = pd.to_numeric(df[column], errors="coerce")
        df[column] = values
    return df.sort_values("date")


def parse_all_subscription_dataframe(raw_rows: list) -> pd.DataFrame:
    """Map sheet headers to daily metrics without tag filtering or aggregation."""
    return _parse_subscription_dataframe(
        raw_rows, ALL_SUBSCRIPTION_COLUMNS, "All Subscription",
        aliases={"Total Subscription (users)": "unique_subscribers"},
    )


FIRST_SUBS_COLUMNS = {
    "Tanggal": "date",
    "Register (Qty)": "register_qty",
    "First Subscription (Qty)": "first_subscription_qty",
    "First Subscription (Amount)": "first_subscription_amount",
    "First Subscription Auto Closing (User)": "first_subscription_auto_closing_users",
    "First Subscription Auto Closing (Amount)": "first_subscription_auto_closing_amount",
    "First Subscription Closing Consultant (users)": "first_subscription_consultant_users",
    "First Subscription Closing Consultant (Amount)": "first_subscription_consultant_amount",
}


def parse_first_subs_dataframe(raw_rows: list) -> pd.DataFrame:
    """Map sheet headers to daily metrics without tag filtering or aggregation."""
    return _parse_subscription_dataframe(raw_rows, FIRST_SUBS_COLUMNS, "First Subs")


