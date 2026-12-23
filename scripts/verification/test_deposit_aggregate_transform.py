"""Characterize daily deposit sheet parsing without external data."""

from datetime import date

import pandas as pd
import pytest

from app.etl.transform import (
    ALL_DEPO_COLUMNS,
    FIRST_DEPO_COLUMNS,
    parse_all_depo_dataframe,
    parse_first_depo_dataframe,
)


@pytest.mark.parametrize("parser,columns,label", [
    (parse_all_depo_dataframe, ALL_DEPO_COLUMNS, "All Depo"),
    (parse_first_depo_dataframe, FIRST_DEPO_COLUMNS, "First Depo"),
])
def test_deposit_parser_handles_aliases_sorting_and_empty(parser, columns, label):
    headers = [header.replace("Closing Consultant", "Closing with Consulant") for header in columns]
    values = ["4"] * (len(headers) - 1)
    frame = parser([headers, ["2026-11-02", *values], ["2026-11-01", *values]])
    assert list(frame.columns) == list(columns.values())
    assert list(frame["date"]) == [date(2026, 11, 1), date(2026, 11, 2)]
    assert all(pd.api.types.is_numeric_dtype(frame[column]) for column in frame.columns[1:])
    assert parser([]).empty
    assert list(parser([]).columns) == list(columns.values())


@pytest.mark.parametrize("parser,columns,label", [
    (parse_all_depo_dataframe, ALL_DEPO_COLUMNS, "All Depo"),
    (parse_first_depo_dataframe, FIRST_DEPO_COLUMNS, "First Depo"),
])
def test_deposit_parser_rejects_invalid_headers_and_dates(parser, columns, label):
    headers = list(columns)
    with pytest.raises(ValueError, match=f"{label} has duplicate headers"):
        parser([headers + [headers[0]]])
    with pytest.raises(ValueError, match=f"Missing columns in {label} sheet"):
        parser([headers[:-1]])
    with pytest.raises(ValueError, match=f"{label} contains invalid dates"):
        parser([headers, ["invalid", *(["1"] * (len(headers) - 1))]])


@pytest.mark.parametrize("parser,columns,label", [
    (parse_all_depo_dataframe, ALL_DEPO_COLUMNS, "All Depo"),
    (parse_first_depo_dataframe, FIRST_DEPO_COLUMNS, "First Depo"),
])
def test_deposit_parser_pads_short_rows_and_rejects_wide_rows(parser, columns, label):
    headers = list(columns)
    result = parser([headers, ["2026-11-01", "2"], []])
    assert result.iloc[0]["date"] == date(2026, 11, 1)
    assert result.iloc[0][list(columns.values())[1]] == 2
    assert pd.isna(result.iloc[0][list(columns.values())[-1]])
    assert len(result) == 1
    with pytest.raises(ValueError, match=f"DQ failed: {label} row exceeds header width"):
        parser([headers, ["2026-11-01", *("1" for _ in headers)]])
