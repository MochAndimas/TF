"""Preserve ETL class and campaign placeholder contracts across aliases."""

import asyncio
import inspect
from datetime import date
from types import SimpleNamespace
from unittest.mock import AsyncMock, Mock

import pandas as pd
from pandas.testing import assert_frame_equal

from app.db.models.external_api import GoogleAds
from app.etl import job_runner, pipelines
from app.utils.campaign.base import CampaignDataBase
from app.utils.campaign.repository import CampaignRepository
from app.utils.campaign.serializer import CampaignSerializer


DAY = date(2026, 11, 2)


def test_etl_alias_preserves_class_identity_subclass_new_and_patch(monkeypatch):
    legacy = pipelines.GoogleSheetApi
    descriptive = pipelines.AnalyticsEtlPipelines
    assert descriptive is legacy and descriptive.__name__ == "GoogleSheetApi"
    assert job_runner.GoogleSheetApi is legacy

    class SyntheticPipeline(descriptive):
        pass

    instance = legacy.__new__(SyntheticPipeline)
    assert isinstance(instance, descriptive) and isinstance(instance, legacy)
    sentinel = object()
    monkeypatch.setattr(legacy, "synthetic_alias_patch", sentinel, raising=False)
    assert descriptive.synthetic_alias_patch is sentinel


def test_placeholder_aliases_preserve_objects_signatures_and_exact_rows():
    serializer = CampaignSerializer()
    assert CampaignSerializer.__dict__["empty_ads_frame"] is CampaignSerializer.__dict__["placeholder_ads_frame"]
    assert CampaignSerializer.__dict__["empty_depo_frame"] is CampaignSerializer.__dict__["placeholder_deposit_frame"]
    assert inspect.signature(serializer.empty_ads_frame) == inspect.signature(serializer.placeholder_ads_frame)
    assert inspect.signature(serializer.empty_depo_frame) == inspect.signature(serializer.placeholder_deposit_frame)

    ads = pd.DataFrame({"date": [DAY], "campaign_id": ["No data"], "campaign_name": ["No data"],
                        "ad_group": ["No data"], "ad_name": ["No data"], "campaign_source": ["No data"],
                        "campaign_type": ["No data"], "cost": [0], "impressions": [0], "clicks": [0], "leads": [0]})
    deposit = pd.DataFrame({"tanggal_regis": [DAY], "campaign_id": ["No data"], "campaign_name": ["No data"],
                            "campaign_source": ["No data"], "campaign_type": ["No data"],
                            "user_status": ["No data"], "email": ["No data"], "first_depo": [0.0]})
    assert_frame_equal(serializer.empty_ads_frame(to_date=DAY), ads)
    assert_frame_equal(serializer.placeholder_ads_frame(to_date=DAY), ads)
    assert_frame_equal(serializer.empty_depo_frame(to_date=DAY), deposit)
    assert_frame_equal(serializer.placeholder_deposit_frame(to_date=DAY), deposit)


def test_existing_campaign_paths_still_use_legacy_patch_points():
    async def scenario():
        cache = SimpleNamespace(make_key=Mock(return_value="key"), get=Mock(return_value=None),
                                set=Mock(side_effect=lambda key, value: value))
        empty_result = SimpleNamespace(fetchall=lambda: [])
        serializer = CampaignSerializer()
        ads_sentinel = pd.DataFrame({"sentinel": ["ads"]})
        depo_sentinel = pd.DataFrame({"sentinel": ["deposit"]})
        serializer.empty_ads_frame = Mock(return_value=ads_sentinel)
        serializer.empty_depo_frame = Mock(return_value=depo_sentinel)

        service = CampaignDataBase(session=None, from_date=DAY, to_date=DAY)
        service.cache_adapter, service.serializer = cache, serializer
        service._execute_query = AsyncMock(return_value=empty_result)
        ads = await service._read_ads_db_with_range(GoogleAds, DAY, DAY)
        assert ads is ads_sentinel
        serializer.empty_ads_frame.assert_called_once_with(DAY)

        repository = CampaignRepository(execute_query=AsyncMock(return_value=empty_result), cache=cache, serializer=serializer)
        deposit = await repository.read_depo(from_date=DAY, to_date=DAY)
        assert deposit is depo_sentinel
        serializer.empty_depo_frame.assert_called_once_with(DAY)

    asyncio.run(scenario())
