"""Keep signed daily likes from YouTube while retaining other quality checks."""
import asyncio
from datetime import date

import pytest
from sqlalchemy import select
from sqlalchemy.ext.asyncio import async_sessionmaker, create_async_engine

from app.db.models.external_api import YouTubeDailyInsight
from app.etl.load import build_youtube_daily_insight_rows, upsert_youtube_daily_insight_rows
from app.etl.quality import validate_youtube_daily_insight_dataframe
from app.etl.transform import parse_youtube_daily_insight_dataframe

ROW = {"date": "2026-11-06", "views": 50893, "watch_hours": 1082.7666666666667,
       "subscribers_gained": 45, "subscribers_lost": 29, "net_subscribers": 16,
       "likes": -183, "comments": 10, "shares": 103, "average_view_duration": 164.0}


def test_signed_likes_survive_transform_validation_and_database_upsert():
    async def run():
        engine = create_async_engine("sqlite+aiosqlite:///:memory:")
        async with engine.begin() as conn:
            await conn.run_sync(YouTubeDailyInsight.__table__.create)
        try:
            async with async_sessionmaker(engine)() as session:
                for likes in (-183, -184):
                    df = parse_youtube_daily_insight_dataframe([{**ROW, "likes": likes}])
                    validate_youtube_daily_insight_dataframe(df)
                    await upsert_youtube_daily_insight_rows(session, build_youtube_daily_insight_rows(df, date(2026, 11, 27)))
                    await session.commit()
                records = (await session.scalars(select(YouTubeDailyInsight))).all()
                assert len(records) == 1
                assert records[0].likes == -184
                assert records[0].views == 50893
        finally:
            await engine.dispose()
    asyncio.run(run())


@pytest.mark.parametrize("metric", ["views", "watch_hours", "subscribers_gained", "subscribers_lost",
                                  "comments", "shares", "average_view_duration"])
def test_other_negative_metrics_remain_invalid(metric):
    df = parse_youtube_daily_insight_dataframe([{**ROW, metric: -1}])
    with pytest.raises(ValueError, match="negative metrics"):
        validate_youtube_daily_insight_dataframe(df)


def test_duplicate_dates_and_inconsistent_net_remain_invalid():
    with pytest.raises(ValueError, match="duplicate key"):
        validate_youtube_daily_insight_dataframe(parse_youtube_daily_insight_dataframe([ROW, ROW]))
    with pytest.raises(ValueError, match="inconsistent net"):
        validate_youtube_daily_insight_dataframe(parse_youtube_daily_insight_dataframe([{**ROW, "net_subscribers": 0}]))
