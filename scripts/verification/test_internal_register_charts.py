"""Check Internal Register chart payloads with synthetic activity."""

import asyncio
from datetime import date

import pandas as pd
import pytest

from app.api.v1.functions import fetch_internal_register


@pytest.mark.parametrize("name", [
    "_daily_trend_chart", "_source_mix_chart", "_cumulative_trend_chart",
    "_campaign_heatmap_chart", "_type_mix_chart", "_tag_mix_chart", "_top_campaign_chart",
])
def test_register_chart_payload_and_empty_state(name):
    async def scenario():
        frame = pd.DataFrame([{
            "date": date(2026, 11, 1), "campaign_id": "c1", "campaign_name": "Campaign",
            "ad_source": "google_ads", "ad_type": "user_acquisition", "tag_name": "Tag",
            "total_regis": 4,
        }])
        chart = getattr(fetch_internal_register, name)
        populated = await chart(frame)
        assert populated["rows"]
        assert populated["figure"]["data"]
        empty = await chart(frame.iloc[:0])
        assert empty["rows"] == []
        assert empty["figure"]["layout"]["annotations"][0]["text"] == "No register data for selected date range"

    asyncio.run(scenario())
