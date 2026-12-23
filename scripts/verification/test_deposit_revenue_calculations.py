"""Characterize deposit revenue calculations without operational data."""

from types import SimpleNamespace

from app.api.v1.functions import fetch_deposit_revenue as revenue
from app.utils.overview.shared import USD_TO_IDR_RATE


def test_deposit_metrics_keep_empty_zero_and_decimal_behavior():
    assert revenue._topup_metrics({"amount": 0.3, "qty": 3}, {"amount": 0.1, "qty": 1}) == {
        "amount": 0.2, "qty": 2, "average": 0.1,
    }
    assert revenue._topup_metrics({}, {"amount": 2, "qty": 1}) == {
        "amount": None, "qty": None, "average": None,
    }
    assert revenue._register_to_deposit_rate(0, 10) == 0
    assert revenue._register_to_deposit_rate(1, 0) is None
    assert revenue._usd_first_deposit_metrics(0, None) == {"amount": None, "qty": None, "average": None}
    assert revenue._usd_first_deposit_metrics(0, 2) == {
        "amount": float(2 * USD_TO_IDR_RATE), "qty": 0, "average": None,
    }
    assert revenue._summarize_daily_amount_qty([]) == {"amount": None, "qty": None, "average": None}
    assert revenue._summarize_daily_amount_qty([{"qty": 2, "amount": 0.1}, {"qty": 1, "amount": 0.2}]) == {
        "amount": 0.3, "qty": 3, "average": 0.09999999999999999,
    }


def test_deposit_source_attribution_and_growth():
    rows = [SimpleNamespace(user_id="a", first_depo=1.5), SimpleNamespace(user_id="a", first_depo=2.5)]
    assert revenue._ads_first_deposit_metrics(rows) == {
        "amount": float(4 * USD_TO_IDR_RATE), "qty": 1, "average": float(4 * USD_TO_IDR_RATE),
    }
    total = {"amount": 100.0, "qty": 5}
    ads = {"amount": 30.0, "qty": 2}
    social = {"amount": 10.0, "qty": 1}
    assert revenue._organic_first_deposit_metrics(total, ads, social) == {
        "amount": 60.0, "qty": 2, "average": 30.0,
    }
    assert revenue._organic_first_deposit_metrics({"amount": None, "qty": None}, ads, social) == {
        "amount": None, "qty": None, "average": None,
    }
    result = revenue._deposit_with_growth({"qty": 2, "amount": None}, {"qty": 1, "amount": 4})
    assert result["metrics"] == {"qty": 2, "amount": None}
    assert result["growth_percentage"] == {"qty": 100.0, "amount": None}
