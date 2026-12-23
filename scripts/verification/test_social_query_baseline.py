"""Preserve social analytics read order and empty responses in SQLite."""

import asyncio
import json
from datetime import date
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import AsyncMock
from unittest.mock import patch

import app.db.models  # noqa: F401
import httpx
import pandas as pd
import pytest
from fastapi import FastAPI
from sqlalchemy import event
from sqlalchemy.ext.asyncio import async_sessionmaker, create_async_engine
from sqlalchemy.pool import StaticPool

from app.api.v1.functions.fetch_instagram import fetch_instagram_analytics_payload
from app.api.v1.functions.fetch_facebook import fetch_facebook_analytics_payload
from app.api.v1.functions.fetch_tiktok import fetch_tiktok_analytics_payload
from app.api.v1.functions.fetch_youtube import fetch_youtube_analytics_payload
from app.db.base import SqliteBase
from app.db.session import get_db
from app.api.v1.endpoint import facebook, instagram_token, tiktok, youtube
from app.utils.user_utils import get_current_user


SNAPSHOT = Path(__file__).parent / "fixtures" / "social_query_baseline.json"
DAY = date(2026, 11, 2)


async def collect_cases():
    engine = create_async_engine("sqlite+aiosqlite:///:memory:", poolclass=StaticPool)
    try:
        async with engine.begin() as connection:
            await connection.run_sync(SqliteBase.metadata.create_all)
        statements = []

        @event.listens_for(engine.sync_engine, "before_cursor_execute")
        def record(_conn, _cursor, statement, parameters, _context, _executemany):
            statements.append({"sql": " ".join(statement.split()), "parameters": parameters})

        factory = async_sessionmaker(engine, expire_on_commit=False)
        result = {}
        async with factory() as session:
            for name, fetch in (("instagram", fetch_instagram_analytics_payload),
                                ("facebook", fetch_facebook_analytics_payload),
                                ("tiktok", fetch_tiktok_analytics_payload),
                                ("youtube", fetch_youtube_analytics_payload)):
                statements.clear()
                payload = await fetch(session, start_date=DAY, end_date=DAY)
                result[name] = {"payload": payload, "queries": list(statements)}
        return json.loads(json.dumps(result, default=str))
    finally:
        await engine.dispose()


def test_social_queries_and_empty_payloads_match_baseline():
    expected = json.loads(SNAPSHOT.read_text(encoding="utf-8"))
    assert asyncio.run(collect_cases()) == expected


def test_social_endpoints_preserve_status_payload_and_failure_handling():
    async def scenario():
        engine = create_async_engine("sqlite+aiosqlite:///:memory:", poolclass=StaticPool)
        try:
            async with engine.begin() as connection:
                await connection.run_sync(SqliteBase.metadata.create_all)
            factory = async_sessionmaker(engine, expire_on_commit=False)
            app = FastAPI()
            for router in (instagram_token.router, facebook.router, tiktok.router, youtube.router):
                app.include_router(router)

            async def database():
                async with factory() as session:
                    yield session

            async def user():
                return SimpleNamespace(role="superadmin")

            app.dependency_overrides[get_db] = database
            app.dependency_overrides[get_current_user] = user
            expected = json.loads(SNAPSHOT.read_text(encoding="utf-8"))
            params = {"start_date": DAY.isoformat(), "end_date": DAY.isoformat()}
            async with httpx.AsyncClient(transport=httpx.ASGITransport(app=app), base_url="http://test") as client:
                for name in ("instagram", "facebook", "tiktok", "youtube"):
                    response = await client.get(f"/api/{name}/analytics", params=params)
                    assert response.status_code == 200 and response.json()["success"]
                    assert response.json()["data"] == expected[name]["payload"]
                    invalid = await client.get(f"/api/{name}/analytics", params={"start_date": "2026-11-03", "end_date": "2026-11-02"})
                    assert invalid.status_code == 400

                async def failing_database():
                    session = AsyncMock()
                    session.execute.side_effect = RuntimeError("synthetic database failure")
                    yield session

                app.dependency_overrides[get_db] = failing_database
                for name in ("instagram", "facebook", "tiktok", "youtube"):
                    response = await client.get(f"/api/{name}/analytics", params=params)
                    assert response.status_code == 500
                    assert "internal error" in response.json()["detail"].lower()
        finally:
            await engine.dispose()

    asyncio.run(scenario())


@pytest.mark.parametrize("platform", ["instagram", "facebook", "tiktok", "youtube"])
def test_social_facade_read_and_revenue_patch_points(platform):
    import importlib

    module = importlib.import_module(f"app.api.v1.functions.fetch_{platform}")
    daily_name = "_read_instagram_rows" if platform == "instagram" else "_read_daily_rows"
    media_name = "_read_instagram_media_rows" if platform == "instagram" else "_read_media_rows"
    with patch.object(module, daily_name, new_callable=AsyncMock, return_value=pd.DataFrame()) as daily, \
         patch.object(module, media_name, new_callable=AsyncMock, return_value=pd.DataFrame()) as media, \
         patch.object(module, "fetch_socmed_revenue", new_callable=AsyncMock, return_value={}) as revenue:
        payload = asyncio.run(getattr(module, f"fetch_{platform}_analytics_payload")(
            None, start_date=DAY, end_date=DAY,
        ))
    assert payload["revenue"] == {}
    assert daily.await_count == media.await_count == 2
    revenue.assert_awaited_once()
