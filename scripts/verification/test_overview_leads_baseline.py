"""Compare Overview Leads payloads against a synthetic pre-refactor snapshot."""

import asyncio
import json
from datetime import date, datetime
from pathlib import Path

import app.db.models  # noqa: F401
from sqlalchemy.ext.asyncio import async_sessionmaker, create_async_engine
from sqlalchemy.pool import StaticPool

from app.api.v1.functions.fetch_overview_leads import fetch_overview_leads_acquisition_payload
from app.db.base import SqliteBase
from app.db.models.external_api import Campaign, DailyRegister, DataDepo, DataMsDeposit, GoogleAds
from app.utils.overview import OverviewLeadsAcquisitionData
from app.utils.overview.shared import USD_TO_IDR_RATE
from scripts.verification.test_api_contract_baseline import _without_plotly_template


SNAPSHOT = Path(__file__).parent / "fixtures" / "overview_leads_baseline.json"
DAY = date(2026, 11, 2)


async def collect_contracts():
    engine = create_async_engine("sqlite+aiosqlite:///:memory:", poolclass=StaticPool)
    try:
        async with engine.begin() as connection:
            await connection.run_sync(SqliteBase.metadata.create_all)
        factory = async_sessionmaker(engine, expire_on_commit=False)
        async with factory() as session:
            session.add(Campaign(campaign_id="synthetic", campaign_name="Synthetic",
                                 ad_source="google_ads", ad_type="user_acquisition",
                                 created_at=datetime(2026, 11, 1)))
            await session.commit()
            session.add_all([
                DailyRegister(date=DAY, campaign_id="synthetic", tag_name="CP1", total_regis=3, pull_date=DAY),
                GoogleAds(date=DAY, campaign_id="synthetic", campaign_name="Synthetic",
                          ad_group="Synthetic", ad_name="Synthetic", cost=100, impressions=7,
                          clicks=3, leads=2, pull_date=DAY),
            ])
            await session.commit()
            result = {}
            for name, day in (("current", DAY), ("empty", date(2026, 10, 1))):
                leads = await OverviewLeadsAcquisitionData.load_data(session, day, day)
                result[name] = await fetch_overview_leads_acquisition_payload(leads, day, day)
            return json.loads(json.dumps(result, default=str))
    finally:
        await engine.dispose()


def test_overview_leads_matches_pre_refactor_baseline():
    expected = json.loads(SNAPSHOT.read_text(encoding="utf-8"))
    # Streamlit changes Plotly's global default template when imported; retain
    # chart data and explicit layout while ignoring that process-global default.
    assert _without_plotly_template(asyncio.run(collect_contracts())) == _without_plotly_template(expected)


def test_overview_leads_source_periods_modes_and_cached_frames():
    async def scenario():
        engine = create_async_engine("sqlite+aiosqlite:///:memory:", poolclass=StaticPool)
        try:
            async with engine.begin() as connection:
                await connection.run_sync(SqliteBase.metadata.create_all)
            factory = async_sessionmaker(engine, expire_on_commit=False)
            previous = date(2026, 11, 1)
            async with factory() as session:
                session.add_all([
                    Campaign(campaign_id=kind, campaign_name=kind, ad_source="google_ads",
                             ad_type=kind, created_at=datetime(2026, 11, 1))
                    for kind in ("user_acquisition", "brand_awareness", "remarketing")
                ])
                await session.commit()
                session.add_all([
                    GoogleAds(date=day, campaign_id=kind, campaign_name=kind, ad_group="group",
                              ad_name="synthetic", cost=cost, impressions=10, clicks=2, leads=0, pull_date=DAY)
                    for day, kind, cost in ((DAY, "user_acquisition", 100),
                                            (previous, "user_acquisition", 50),
                                            (DAY, "brand_awareness", 20), (DAY, "remarketing", 30))
                ] + [
                    DailyRegister(date=day, campaign_id="user_acquisition", tag_name="CP1",
                                  total_regis=total, pull_date=DAY)
                    for day, total in ((DAY, 4), (previous, 2))
                ] + [
                    DataDepo(user_id=number, tanggal_regis=day, campaign_id="user_acquisition",
                             first_depo=amount, pull_date=DAY)
                    for number, day, amount in ((1, DAY, 2), (2, previous, 1))
                ] + [
                    DataMsDeposit(email="synthetic@example.invalid", campaign_id="remarketing", tag="CP1",
                                  last_activity=DAY, last_depo=DAY, last_depo_amount=3, pull_date=DAY),
                ])
                await session.commit()
                service = await OverviewLeadsAcquisitionData.load_data(session, DAY, DAY)
                metrics = await service.metrics_with_growth(DAY, DAY)
                assert metrics["current_period"]["metrics"]["leads"] == 4
                assert metrics["previous_period"]["metrics"]["leads"] == 2
                assert metrics["current_period"]["metrics"]["first_deposit"] == 2 * USD_TO_IDR_RATE
                modes = await service.cost_to_revenue_modes_payload(DAY, DAY)
                for mode, cost, revenue in (("user_acquisition", 100, 2), ("brand_awareness", 20, 0),
                                            ("remarketing", 30, 3), ("overall", 150, 5)):
                    values = modes[mode]["metrics_with_growth"]["current_period"]["metrics"]
                    assert values["cost_to_revenue_cost"] == cost
                    assert values["revenue"] == revenue * USD_TO_IDR_RATE
                    assert modes[mode]["chart"]["rows"][0]["cost"] == cost
                service.df_ads.loc[:, "cost"] = 777
                assert (await service._ads_for_range(DAY, DAY))["cost"].tolist() == [777]
                assert (await service._ads_for_range(previous, previous))["cost"].tolist() == [50]
        finally:
            await engine.dispose()

    asyncio.run(scenario())
