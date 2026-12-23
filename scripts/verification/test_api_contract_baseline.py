"""Compare affected API contracts against sanitized synthetic baseline responses."""

import asyncio
import json
from datetime import date, datetime
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import patch

import httpx
from fastapi import FastAPI
from sqlalchemy.ext.asyncio import async_sessionmaker, create_async_engine
from sqlalchemy.pool import StaticPool

import app.db.models  # noqa: F401
from app.api.v1.endpoint import campaign, deposit_revenue, install, instagram_token
from app.db.base import SqliteBase
from app.db.models.external_api import (
    AllDepo, AppleInstall, Campaign, DailyRegister, DataMsDeposit, FirstDepo,
    GoogleAds, InstagramInsights, InstagramMediaInsights, PlayConsoleInstallMetrics,
)
from app.db.session import get_db
from app.utils.user_utils import get_current_user


SNAPSHOT = Path(__file__).parent / "fixtures" / "api_contract_baseline.json"
DAY = date(2026, 11, 1)


def _without_plotly_template(value):
    """Keep chart content and layout while omitting Plotly's large default template."""
    if isinstance(value, dict):
        return {key: _without_plotly_template(item) for key, item in value.items() if key != "template"}
    if isinstance(value, list):
        return [_without_plotly_template(item) for item in value]
    return value


async def collect_contracts():
    engine = create_async_engine("sqlite+aiosqlite:///:memory:", poolclass=StaticPool)
    try:
        async with engine.begin() as connection:
            await connection.run_sync(SqliteBase.metadata.create_all)
        factory = async_sessionmaker(engine, expire_on_commit=False)
        async with factory() as session:
            session.add(Campaign(campaign_id="synthetic", campaign_name="GG - UA - Synthetic",
                                 ad_source="google_ads", ad_type="user_acquisition",
                                 created_at=datetime(2026, 11, 1)))
            await session.commit()
            session.add_all([
                DailyRegister(date=DAY, campaign_id="synthetic", tag_name="CP1", total_regis=3, pull_date=DAY),
                DataMsDeposit(email="example@example.invalid", campaign_id="synthetic", tag="CP1",
                              last_activity=DAY, pull_date=DAY),
                GoogleAds(date=DAY, campaign_id="synthetic", campaign_name="GG - UA - Synthetic",
                          ad_group="Synthetic group", ad_name="Synthetic ad", cost=100, impressions=7,
                          clicks=3, leads=2, pull_date=DAY),
                InstagramInsights(date=DAY, total_followers=100, new_followers=3, total_engagement=17,
                                  likes=11, comments=2, shares=2, saves=2, pull_date=DAY),
                InstagramMediaInsights(date=DAY, media_id="synthetic-media", media_type="IMAGE",
                                       media_product_type="FEED", timestamp=datetime(2026, 11, 1, 10),
                                       caption="#synthetic", likes=11, comments=2, shares=2, saves=2,
                                       reach=80, views=90, total_engagement=17, pull_date=DAY),
                PlayConsoleInstallMetrics(date=DAY, package_name="synthetic.app", country="ID",
                                          installers=9, uninstallers=2, active_devices=40, pull_date=DAY),
                AppleInstall(date=DAY, first_time_downloads=4, redownloads=1,
                             total_downloads=5, deletions=None, active_devices=20, pull_date=DAY),
            ])
            for model in (AllDepo, FirstDepo):
                values = {column.name: 3 for column in model.__table__.columns
                          if column.name not in {"date", "pull_date"}}
                session.add(model(**values, date=DAY, pull_date=DAY))
            await session.commit()

        app = FastAPI()
        for router in (campaign.router, deposit_revenue.router, install.router, instagram_token.router):
            app.include_router(router)

        async def override_db():
            async with factory() as session:
                yield session

        async def override_user():
            return SimpleNamespace(role="superadmin")

        app.dependency_overrides[get_db] = override_db
        app.dependency_overrides[get_current_user] = override_user
        cases = {
            "campaign": ("/api/campaign/user-acquisition", {}),
            "register": ("/api/campaign/internal-register", {}),
            "login": ("/api/campaign/login-activity", {}),
            "instagram": ("/api/instagram/analytics", {}),
            "install": ("/api/install/analytics", {}),
            "install_filtered": ("/api/install/analytics", {"country": "ID", "package_name": "synthetic.app"}),
            "install_empty": ("/api/install/analytics", {"package_name": "absent"}),
            "deposit": ("/api/deposit-revenue/analytics", {}),
            "management": ("/api/deposit-revenue/register-total", {}),
            "invalid_source": ("/api/campaign/internal-register", {"source": "invalid"}),
            "invalid_date_range": ("/api/install/analytics", {"start_date": "2026-11-02"}),
            "invalid_date": ("/api/instagram/analytics", {"end_date": "not-a-date"}),
        }
        output = {}
        with patch("app.utils.campaign.cache_adapter.analytics_dataframe_cache_enabled", return_value=False):
            async with httpx.AsyncClient(transport=httpx.ASGITransport(app=app), base_url="http://test") as client:
                for name, (path, extra) in cases.items():
                    params = {"start_date": "2026-11-01", "end_date": "2026-11-01", **extra}
                    response = await client.get(path, params=params)
                    output[name] = {"status": response.status_code, "body": _without_plotly_template(response.json())}

                async def denied_user():
                    return SimpleNamespace(role="synthetic_denied_role")

                app.dependency_overrides[get_current_user] = denied_user
                params = {"start_date": "2026-11-01", "end_date": "2026-11-01"}
                forbidden = await client.get("/api/install/analytics", params=params)
                output["forbidden"] = {"status": forbidden.status_code, "body": forbidden.json()}
                app.dependency_overrides.pop(get_current_user)
                unauthenticated = await client.get("/api/install/analytics", params=params)
                output["unauthenticated"] = {"status": unauthenticated.status_code, "body": unauthenticated.json()}
        return output
    finally:
        await engine.dispose()


def test_synthetic_api_contracts_match_baseline():
    expected = json.loads(SNAPSHOT.read_text(encoding="utf-8"))
    assert asyncio.run(collect_contracts()) == expected
