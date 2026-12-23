"""Characterize subscription sheet parsing without external data."""

from datetime import date

import pandas as pd
import pytest

from app.etl.subscription_transform import (
    ALL_SUBSCRIPTION_COLUMNS,
    FIRST_SUBS_COLUMNS,
    parse_all_subscription_dataframe,
    parse_first_subs_dataframe,
)


@pytest.mark.parametrize("parser,columns,label", [
    (parse_all_subscription_dataframe, ALL_SUBSCRIPTION_COLUMNS, "All Subscription"),
    (parse_first_subs_dataframe, FIRST_SUBS_COLUMNS, "First Subs"),
])
def test_subscription_parser_contract(parser, columns, label):
    headers = list(columns)
    frame = parser([headers, ["2026-11-02", "2"], [],
                    ["2026-11-01", *("4" for _ in headers[1:])]])
    assert list(frame.columns) == list(columns.values())
    assert frame["date"].tolist() == [date(2026, 11, 1), date(2026, 11, 2)]
    assert frame.iloc[1][list(columns.values())[1]] == 2
    assert pd.isna(frame.iloc[1][list(columns.values())[-1]])
    assert parser([]).empty
    with pytest.raises(ValueError, match=f"{label} has duplicate headers"):
        parser([headers + [headers[0]]])
    with pytest.raises(ValueError, match=f"Missing columns in {label} sheet"):
        parser([headers[:-1]])
    with pytest.raises(ValueError, match=f"{label} row exceeds header width"):
        parser([headers, ["2026-11-01", *("1" for _ in headers)]])
    with pytest.raises(ValueError, match=f"{label} contains invalid dates"):
        parser([headers, ["invalid", *("1" for _ in headers[1:])]])


def test_all_subscription_alias_and_duplicate_alias():
    headers = list(ALL_SUBSCRIPTION_COLUMNS)
    headers[-1] = "Total Subscription (users)"
    row = ["2026-11-01", 4, 100, 2, 40, 3]
    assert parse_all_subscription_dataframe([headers, row]).iloc[0]["unique_subscribers"] == 3
    with pytest.raises(ValueError, match="All Subscription has duplicate headers"):
        parse_all_subscription_dataframe([headers + ["Total Subscribers"], row + [3]])
