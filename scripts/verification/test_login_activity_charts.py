"""Check Login Activity chart payloads with synthetic activity."""

import asyncio
from datetime import date

import pandas as pd
import pytest

from app.api.v1.functions import fetch_login_activity


@pytest.mark.parametrize("name", [
    "_daily_trend_chart", "_source_mix_chart", "_cumulative_trend_chart",
    "_campaign_heatmap_chart", "_type_mix_chart", "_top_campaign_chart",
])
def test_login_chart_payload_and_empty_state(name):
    async def scenario():
        row = {"date": date(2026, 11, 1), "campaign_id": "c1", "campaign_name": "Campaign",
               "ad_source": "google_ads", "ad_type": "user_acquisition", "email": "test@example.invalid"}
        frame = pd.DataFrame([row, row])
        chart = getattr(fetch_login_activity, name)
        populated = await chart(frame)
        assert populated["rows"] and populated["figure"]["data"]
        assert fetch_login_activity._daily_unique(frame)["total_login"].tolist() == [1]
        empty = await chart(frame.iloc[:0])
        assert empty["rows"] == []
        assert empty["figure"]["layout"]["annotations"][0]["text"] == "No login data for selected date range"

    asyncio.run(scenario())
