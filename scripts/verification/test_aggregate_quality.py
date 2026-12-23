"""Characterize aggregate ETL validation rules and messages."""

from datetime import date

import pandas as pd
import pytest

from app.etl.quality import (
    validate_all_depo_dataframe,
    validate_all_subscription_dataframe,
    validate_first_depo_dataframe,
    validate_first_subs_dataframe,
)


@pytest.mark.parametrize("validate,label,count_column", [
    (validate_all_depo_dataframe, "All Depo", "total_qty"),
    (validate_first_depo_dataframe, "First Depo", "total_qty"),
    (validate_all_subscription_dataframe, "All Subscription", "unique_subscribers"),
    (validate_first_subs_dataframe, "First Subs", "total_users"),
])
def test_aggregate_quality_rules(validate, label, count_column):
    row = {"date": date(2026, 11, 1), count_column: 2, "total_amount": 1.5}
    validate(pd.DataFrame())
    validate(pd.DataFrame([row]))
    with pytest.raises(ValueError, match=f"{label} contains invalid dates"):
        validate(pd.DataFrame([{**row, "date": date(1899, 1, 1)}]))
    with pytest.raises(ValueError, match=f"{label} contains duplicate dates"):
        validate(pd.DataFrame([row, row]))
    for value in [-1, float("inf"), "invalid"]:
        with pytest.raises(ValueError, match=f"{label} has invalid values in total_amount"):
            validate(pd.DataFrame([{**row, "total_amount": value}]))
    with pytest.raises(ValueError, match=f"{label} requires whole counts in {count_column}"):
        validate(pd.DataFrame([{**row, count_column: 1.5}]))


def test_count_suffixes_remain_source_specific():
    frame = pd.DataFrame([{"date": date(2026, 11, 1), "other_users": 1.5,
                           "other_subscribers": 2.5}])
    validate_all_depo_dataframe(frame)
    validate_first_depo_dataframe(frame)
    with pytest.raises(ValueError, match="whole counts in other_subscribers"):
        validate_all_subscription_dataframe(frame)
    with pytest.raises(ValueError, match="whole counts in other_users"):
        validate_first_subs_dataframe(frame)
