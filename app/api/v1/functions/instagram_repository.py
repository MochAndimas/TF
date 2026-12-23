"""Instagram analytics database reads."""

from __future__ import annotations

from datetime import date

import pandas as pd
from sqlalchemy import select
from sqlalchemy.ext.asyncio import AsyncSession

from app.db.models.external_api import InstagramInsights, InstagramMediaInsights


def _empty_instagram_frame() -> pd.DataFrame:
    """Return an empty Instagram dataframe with the expected analytics columns."""
    return pd.DataFrame(
        columns=[
            "date",
            "total_followers",
            "new_followers",
            "unfollowers",
            "total_engagement",
            "likes",
            "comments",
            "shares",
            "saves",
            "engagement_rate",
        ]
    )


def _empty_instagram_media_frame() -> pd.DataFrame:
    """Return an empty Instagram media dataframe with analytics columns."""
    return pd.DataFrame(
        columns=[
            "date",
            "media_id",
            "media_type",
            "media_product_type",
            "timestamp",
            "caption",
            "permalink",
            "likes",
            "comments",
            "shares",
            "saves",
            "reach",
            "views",
            "reels_watch_time",
            "reels_avg_watch_time",
            "profile_visits",
            "follows",
            "engagement_rate",
            "total_engagement",
        ]
    )


async def _read_instagram_rows(
    session: AsyncSession,
    *,
    start_date: date,
    end_date: date,
) -> pd.DataFrame:
    query = (
        select(
            InstagramInsights.date.label("date"),
            InstagramInsights.total_followers.label("total_followers"),
            InstagramInsights.new_followers.label("new_followers"),
            InstagramInsights.unfollowers.label("unfollowers"),
            InstagramInsights.total_engagement.label("total_engagement"),
            InstagramInsights.likes.label("likes"),
            InstagramInsights.comments.label("comments"),
            InstagramInsights.shares.label("shares"),
            InstagramInsights.saves.label("saves"),
        )
        .where(InstagramInsights.date.between(start_date, end_date))
        .order_by(InstagramInsights.date)
    )
    result = await session.execute(query)
    rows = result.fetchall()
    if not rows:
        return _empty_instagram_frame()

    df = pd.DataFrame(rows)
    df["date"] = pd.to_datetime(df["date"]).dt.date
    metric_columns = [
        "total_followers",
        "new_followers",
        "unfollowers",
        "total_engagement",
        "likes",
        "comments",
        "shares",
        "saves",
    ]
    for column in metric_columns:
        df[column] = pd.to_numeric(df[column], errors="coerce").fillna(0).astype(int)
    return df


async def _read_instagram_media_rows(
    session: AsyncSession,
    *,
    start_date: date,
    end_date: date,
) -> pd.DataFrame:
    query = (
        select(
            InstagramMediaInsights.date.label("date"),
            InstagramMediaInsights.media_id.label("media_id"),
            InstagramMediaInsights.media_type.label("media_type"),
            InstagramMediaInsights.media_product_type.label("media_product_type"),
            InstagramMediaInsights.timestamp.label("timestamp"),
            InstagramMediaInsights.caption.label("caption"),
            InstagramMediaInsights.permalink.label("permalink"),
            InstagramMediaInsights.likes.label("likes"),
            InstagramMediaInsights.comments.label("comments"),
            InstagramMediaInsights.shares.label("shares"),
            InstagramMediaInsights.saves.label("saves"),
            InstagramMediaInsights.reach.label("reach"),
            InstagramMediaInsights.views.label("views"),
            InstagramMediaInsights.reels_watch_time.label("reels_watch_time"),
            InstagramMediaInsights.reels_avg_watch_time.label("reels_avg_watch_time"),
            InstagramMediaInsights.profile_visits.label("profile_visits"),
            InstagramMediaInsights.follows.label("follows"),
            InstagramMediaInsights.total_engagement.label("total_engagement"),
        )
        .where(InstagramMediaInsights.date.between(start_date, end_date))
        .order_by(InstagramMediaInsights.date, InstagramMediaInsights.media_product_type, InstagramMediaInsights.media_id)
    )
    result = await session.execute(query)
    rows = result.fetchall()
    if not rows:
        return _empty_instagram_media_frame()

    df = pd.DataFrame(rows)
    df["date"] = pd.to_datetime(df["date"]).dt.date
    df["timestamp"] = pd.to_datetime(df["timestamp"], errors="coerce")
    for column in [
        "likes",
        "comments",
        "shares",
        "saves",
        "reach",
        "views",
        "reels_watch_time",
        "reels_avg_watch_time",
        "profile_visits",
        "follows",
        "total_engagement",
    ]:
        df[column] = pd.to_numeric(df[column], errors="coerce").fillna(0).astype(int)
    for column in ["media_id", "media_type", "media_product_type", "caption", "permalink"]:
        df[column] = df[column].fillna("").astype(str)
    return df
