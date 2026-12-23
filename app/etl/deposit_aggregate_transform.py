"""Parse daily deposit aggregate sheet data."""

import pandas as pd


ALL_DEPO_COLUMNS = {
    'Tanggal': 'date',
    'Total Deposit (Qty)': 'total_deposit_qty',
    'Total Deposit (user)': 'total_deposit_user_qty',
    'Total Deposit (amount)': 'total_deposit_amount',
    'Total Deposit Auto Closing (Qty)': 'total_deposit_auto_closing_qty',
    'Total Deposit Auto Closing (user)': 'total_deposit_auto_closing_user_qty',
    'Total Deposit Auto Closing (Amount)': 'total_deposit_auto_closing_amount',
    'Total Deposit Closing Consultant (Qty)': 'total_deposit_consultant_qty',
    'Total Deposit Closing Consultant (user)': 'total_deposit_consultant_user_qty',
    'Total Deposit Closing Consultant (Amount)': 'total_deposit_consultant_amount',
}

FIRST_DEPO_COLUMNS = {
    'Tanggal': 'date',
    'Register (Qty)': 'register_qty',
    'First Deposit (Qty)': 'first_deposit_qty',
    'First Deposit (amount)': 'first_deposit_amount',
    'First Deposit Auto Closing (Qty)': 'first_deposit_auto_closing_qty',
    'First Deposit Auto Closing (Amount)': 'first_deposit_auto_closing_amount',
    'First Deposit Closing Consultant (Qty)': 'first_deposit_consultant_qty',
    'First Deposit Closing Consultant (Amount)': 'first_deposit_consultant_amount',
}

def _parse_deposit_aggregate_dataframe(raw_rows: list, column_map: dict, label: str) -> pd.DataFrame:
    """Map deposit aggregate sheet rows using the source's header contract."""
    columns = list(column_map.values())
    if not raw_rows:
        return pd.DataFrame(columns=columns)

    def normalize(header):
        return " ".join(str(header).lower().replace("consultant", "consulant").replace("closing with", "closing").split())

    mapping = {normalize(header): column for header, column in column_map.items()}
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
    df = pd.DataFrame(rows, columns=headers)[columns].copy()
    df["date"] = pd.to_datetime(df["date"], format="%Y-%m-%d", errors="coerce").dt.date
    if df["date"].isna().any():
        raise ValueError(f"DQ failed: {label} contains invalid dates.")
    for column in columns[1:]:
        df[column] = pd.to_numeric(df[column], errors="coerce")
    return df.sort_values("date")


def parse_all_depo_dataframe(raw_rows: list) -> pd.DataFrame:
    """Map sheet headers to daily metrics without tag filtering or aggregation."""
    return _parse_deposit_aggregate_dataframe(raw_rows, ALL_DEPO_COLUMNS, "All Depo")


def parse_first_depo_dataframe(raw_rows: list) -> pd.DataFrame:
    """Map sheet headers to daily metrics without tag filtering or aggregation."""
    return _parse_deposit_aggregate_dataframe(raw_rows, FIRST_DEPO_COLUMNS, "First Depo")


