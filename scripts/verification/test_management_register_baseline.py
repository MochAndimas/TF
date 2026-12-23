"""Preserve management payload and query order using synthetic SQLite data."""

import asyncio
import inspect
import json
from datetime import date, datetime
from pathlib import Path
from unittest.mock import AsyncMock, Mock

import app.db.models  # noqa: F401
import pytest
from fastapi import HTTPException
from sqlalchemy import event
from sqlalchemy.ext.asyncio import async_sessionmaker, create_async_engine
from sqlalchemy.pool import StaticPool

from app.api.v1.functions.fetch_deposit_revenue import fetch_register_total
from app.api.v1.functions import fetch_deposit_revenue
from app.api.v1.endpoint import deposit_revenue
from app.db.base import SqliteBase
from app.db.models.adjust import AdjustRegister
from app.db.models.external_api import (
    AllDepo,
    AllSubscription,
    Campaign,
    DailyRegister,
    DataDepo,
    DataDepoBa,
    DataSocmed,
    FirstDepo,
    FirstSubs,
    GoogleAds,
)


SNAPSHOT = Path(__file__).parent / "fixtures" / "management_register_baseline.json"
DAY = date(2026, 11, 2)
PREVIOUS = date(2026, 11, 1)


async def collect_case(mode):
    engine = create_async_engine("sqlite+aiosqlite:///:memory:", poolclass=StaticPool)
    statements = []
    try:
        async with engine.begin() as connection:
            await connection.run_sync(SqliteBase.metadata.create_all)
        factory = async_sessionmaker(engine, expire_on_commit=False)
        async with factory() as session:
            if mode != "empty":
                value = 3 if mode == "data" else 0
                session.add(
                    Campaign(
                        campaign_id="synthetic",
                        campaign_name="Synthetic",
                        ad_source="google_ads",
                        ad_type="user_acquisition",
                        created_at=datetime(2026, 11, 1),
                    )
                )
                await session.commit()
                for index, day in enumerate((PREVIOUS, DAY), 1):
                    for model in (AllDepo, FirstDepo, AllSubscription, FirstSubs):
                        values = {
                            column.name: value * index
                            for column in model.__table__.columns
                            if column.name not in {"date", "pull_date"}
                        }
                        session.add(model(**values, date=day, pull_date=DAY))
                    session.add(
                        DailyRegister(
                            date=day,
                            campaign_id="synthetic",
                            tag_name="CP1",
                            total_regis=value * index,
                            pull_date=DAY,
                        )
                    )
                    session.add(
                        DataSocmed(
                            tgl_regis=day,
                            id=f"social-{index}",
                            first_depo=float(index) if mode == "data" else None,
                        )
                    )
                    session.add(
                        DataDepo(
                            user_id=index,
                            tanggal_regis=day,
                            campaign_id="synthetic",
                            first_depo=float(index) if mode == "data" else 0,
                            pull_date=DAY,
                        )
                    )
                    session.add(
                        DataDepoBa(
                            user_id=index + 10,
                            tanggal_regis=day,
                            campaign_id="synthetic",
                            first_depo=float(index) if mode == "data" else None,
                            pull_date=DAY,
                        )
                    )
                    session.add(
                        AdjustRegister(
                            event_key=f"event-{index}",
                            app_token="synthetic",
                            environment="sandbox",
                            adid=f"device-{index}",
                            activity_kind="event",
                            occurred_at=datetime(2026, 11, index),
                            created_at=datetime(2026, 11, index),
                            date=day,
                            event_token="synthetic",
                            event_name="register",
                            event_type="register",
                            raw_id=index,
                            source_name="paid" if mode == "data" else "organic",
                            tf_id=f"user-{index}",
                        )
                    )
                    session.add(
                        GoogleAds(
                            date=day,
                            campaign_id="synthetic",
                            campaign_name="Synthetic",
                            ad_group="group",
                            ad_name="ad",
                            cost=10 * index,
                            impressions=5,
                            clicks=2,
                            leads=1,
                            pull_date=DAY,
                        )
                    )
                await session.commit()

            @event.listens_for(engine.sync_engine, "before_cursor_execute")
            def record(_conn, _cursor, statement, parameters, _context, _executemany):
                statements.append({"sql": " ".join(statement.split()), "parameters": parameters})

            payload = await fetch_register_total(session, DAY, DAY)
            return json.loads(json.dumps({"payload": payload, "queries": statements}, default=str))
    finally:
        await engine.dispose()


def test_management_payload_and_query_order_match_baseline():
    expected = json.loads(SNAPSHOT.read_text(encoding="utf-8"))
    actual = {mode: asyncio.run(collect_case(mode)) for mode in ("data", "empty", "zero")}
    assert actual == expected


def test_management_facade_patch_points_remain_effective(monkeypatch):
    cost = AsyncMock(return_value={"synthetic": True})
    growth = Mock(return_value=123.0)
    monkeypatch.setattr(fetch_deposit_revenue, "fetch_management_cost", cost)
    monkeypatch.setattr(fetch_deposit_revenue, "growth_percentage", growth)
    result = asyncio.run(collect_case("data"))["payload"]
    assert result["cost_to_revenue"] == {"synthetic": True}
    assert result["growth_percentage"] == 123.0
    cost.assert_awaited_once()
    assert growth.call_count > 0


def test_invalid_date_range_rejected_before_database_access():
    session = AsyncMock()
    with pytest.raises(HTTPException) as error:
        asyncio.run(fetch_register_total(session, DAY, PREVIOUS))
    assert error.value.status_code == 400
    assert error.value.detail == "start_date cannot be after end_date."
    session.execute.assert_not_awaited()


def test_management_alias_preserves_identity_signature_and_keywords():
    legacy = fetch_deposit_revenue.fetch_register_total
    descriptive = fetch_deposit_revenue.fetch_management_overview_payload
    assert descriptive is legacy
    assert inspect.signature(descriptive) == inspect.signature(legacy)
    assert deposit_revenue.fetch_register_total is legacy


def test_management_alias_forwards_keyword_arguments(monkeypatch):
    build = AsyncMock(return_value={"synthetic": True})
    monkeypatch.setattr(fetch_deposit_revenue._management_register_payload, "build_management_register_payload", build)
    for fetch in (fetch_deposit_revenue.fetch_register_total, fetch_deposit_revenue.fetch_management_overview_payload):
        assert asyncio.run(fetch(session="session", start_date=DAY, end_date=DAY)) == {"synthetic": True}
    assert build.await_count == 2
    for call in build.await_args_list:
        assert call.args == ("session", DAY, DAY)
        assert call.kwargs["facade"] is fetch_deposit_revenue


def test_endpoint_legacy_patch_remains_effective(monkeypatch):
    fetch = AsyncMock(return_value={"synthetic": True})
    monkeypatch.setattr(deposit_revenue, "fetch_register_total", fetch)
    result = asyncio.run(deposit_revenue.deposit_register_total(
        start_date=DAY, end_date=DAY, session="synthetic-session", current_user=None,
    ))
    assert result.success and result.data == {"synthetic": True}
    fetch.assert_awaited_once_with("synthetic-session", DAY, DAY)
