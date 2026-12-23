"""Check provider errors across the refactored date-window pipelines."""

import asyncio
from datetime import date
from types import SimpleNamespace
from unittest.mock import AsyncMock, MagicMock

import pytest
from fastapi import HTTPException

from app.db.models.external_api import FacebookAds, GoogleAds, TikTokAds
from app.etl.pipeline_core import DateWindowPipelineRunner
from app.etl.pipelines import GoogleSheetApi


CASES = [
    ("campaign_ads", "fetch_google_ads_metrics", GoogleAds),
    ("campaign_ads", "fetch_facebook_ads_metrics", FacebookAds),
    ("campaign_ads", "fetch_sheet_values", TikTokAds),
    ("ga4_daily_metrics", "fetch_ga4_daily_metrics", None),
    ("play_console_install_metrics", "fetch_play_console_install_rows", None),
    ("apple_install", "fetch_apple_install_rows", None),
    ("apple_install_snapshot", "fetch_apple_install_rows", None),
    ("first_deposit", "fetch_first_deposit_records", None),
    ("first_deposit_ba", "fetch_first_deposit_records", None),
    ("ms_deposit", "fetch_ms_deposit_records", None),
    ("app_first_deposit", "fetch_app_first_deposit_records", None),
    ("daily_register", "fetch_daily_register_rows", None),
    ("regis_utm_daily", "fetch_regis_utm_daily_rows", None),
    ("all_depo", "fetch_all_depo_rows", None),
    ("first_depo", "fetch_first_depo_rows", None),
    ("all_subscription", "fetch_all_subscription_rows", None),
    ("first_subs", "fetch_first_subs_rows", None),
    ("data_socmed", "fetch_data_socmed_rows", None),
    *((name, f"fetch_{name}", None) for name in (
        "instagram_insights", "instagram_media_insights", "facebook_page_insights",
        "facebook_page_media_insights", "youtube_daily_insight", "youtube_media_insight",
        "tiktok_insights", "tiktok_media_insights",
    )),
]


@pytest.mark.parametrize("source,fetch_name,model", CASES)
def test_provider_exception_does_not_stage_or_replace(source, fetch_name, model):
    async def scenario():
        day = date(2026, 11, 1)
        pipeline = GoogleSheetApi.__new__(GoogleSheetApi)
        DateWindowPipelineRunner.__init__(pipeline)
        fetch = AsyncMock(side_effect=RuntimeError("synthetic provider failure"))
        pipeline.extractor = SimpleNamespace(**{fetch_name: fetch})
        session = AsyncMock()
        session.execute.return_value = MagicMock()
        with pytest.raises(HTTPException) as error:
            if source == "campaign_ads":
                await pipeline.campaign_ads("synthetic", session, model, day, day, "manual", "failure")
            else:
                await getattr(pipeline, source)(session, day, day, "manual", "failure")
        assert error.value.status_code == 500
        assert "synthetic provider failure" in error.value.detail
        fetch.assert_awaited_once()
        session.commit.assert_not_awaited()
        session.add.assert_not_called()

    asyncio.run(scenario())
