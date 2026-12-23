"""Characterize social upserts with temporary SQLite databases."""

import asyncio
from datetime import date, timedelta

import pandas as pd
import pytest
from sqlalchemy import func, select
from sqlalchemy.ext.asyncio import async_sessionmaker, create_async_engine

import app.db.models  # noqa: F401
from app.db.base import SqliteBase
from app.db.models.external_api import (
    FacebookPageInsights, FacebookPageMediaInsights, InstagramInsights, InstagramMediaInsights,
    TikTokInsights, TikTokMediaInsights, YouTubeDailyInsight, YouTubeMediaInsight,
)
from app.etl import load
from scripts.verification.test_social_load_builders import input_row


CASES = [
    (load.build_instagram_insights_rows, load.upsert_instagram_insights_rows, InstagramInsights, "likes"),
    (load.build_instagram_media_insights_rows, load.upsert_instagram_media_insights_rows, InstagramMediaInsights, "likes"),
    (load.build_facebook_page_insights_rows, load.upsert_facebook_page_insights_rows, FacebookPageInsights, "page_fans"),
    (load.build_facebook_page_media_insights_rows, load.upsert_facebook_page_media_insights_rows, FacebookPageMediaInsights, "likes"),
    (load.build_tiktok_insights_rows, load.upsert_tiktok_insights_rows, TikTokInsights, "likes"),
    (load.build_tiktok_media_insights_rows, load.upsert_tiktok_media_insights_rows, TikTokMediaInsights, "likes"),
    (load.build_youtube_daily_insight_rows, load.upsert_youtube_daily_insight_rows, YouTubeDailyInsight, "likes"),
    (load.build_youtube_media_insight_rows, load.upsert_youtube_media_insight_rows, YouTubeMediaInsight, "likes"),
]


@pytest.mark.parametrize("builder,upsert,model,metric", CASES)
def test_social_upsert_is_idempotent_and_obeys_rollback(tmp_path, builder, upsert, model, metric):
    async def scenario():
        engine = create_async_engine(f"sqlite+aiosqlite:///{(tmp_path / 'social.db').as_posix()}")
        try:
            async with engine.begin() as conn:
                await conn.run_sync(SqliteBase.metadata.create_all)
            factory = async_sessionmaker(engine, expire_on_commit=False)
            rows = builder(pd.DataFrame([input_row()]), date(2026, 11, 2))
            async with factory() as session:
                await upsert(session, [])
                await upsert(session, rows)
                await upsert(session, rows)
                await session.commit()
                assert await session.scalar(select(func.count()).select_from(model)) == 1
                await upsert(session, [{**rows[0], metric: 7}])
                await session.rollback()
            async with factory() as observer:
                assert await observer.scalar(select(getattr(model, metric))) == 2
        finally:
            await engine.dispose()

    asyncio.run(scenario())


def test_instagram_upsert_handles_multiple_chunks(tmp_path):
    async def scenario():
        engine = create_async_engine(f"sqlite+aiosqlite:///{(tmp_path / 'chunks.db').as_posix()}")
        try:
            async with engine.begin() as conn:
                await conn.run_sync(SqliteBase.metadata.create_all)
            factory = async_sessionmaker(engine, expire_on_commit=False)
            base = input_row()
            frame = pd.DataFrame([{**base, "date": date(2026, 1, 1) + timedelta(days=i)} for i in range(120)])
            rows = load.build_instagram_insights_rows(frame, date(2026, 11, 2))
            assert len(list(load._iter_row_chunks(rows, len(rows[0])))) > 1
            async with factory() as session:
                await load.upsert_instagram_insights_rows(session, rows)
                await session.commit()
                assert await session.scalar(select(func.count()).select_from(InstagramInsights)) == 120
        finally:
            await engine.dispose()

    asyncio.run(scenario())
