"""Tiktok analytics database reads."""

from __future__ import annotations

from datetime import date

import pandas as pd
from sqlalchemy import select
from sqlalchemy.ext.asyncio import AsyncSession

from app.db.models.external_api import TikTokInsights, TikTokMediaInsights


async def _read_daily_rows(
    session: AsyncSession,
    *,
    start_date: date,
    end_date: date,
) -> pd.DataFrame:
    query = (
        select(
            TikTokInsights.date.label("date"),
            TikTokInsights.followers_snapshot.label("followers_snapshot"),
            TikTokInsights.total_likes.label("total_likes"),
            TikTokInsights.video_count.label("video_count"),
            TikTokInsights.views.label("views"),
            TikTokInsights.likes.label("likes"),
            TikTokInsights.comments.label("comments"),
            TikTokInsights.shares.label("shares"),
            TikTokInsights.engagement.label("engagement"),
            TikTokInsights.engagement_rate.label("engagement_rate"),
        )
        .where(TikTokInsights.date.between(start_date, end_date))
        .order_by(TikTokInsights.date)
    )
    rows = (await session.execute(query)).fetchall()
    if not rows:
        return pd.DataFrame()

    df = pd.DataFrame(rows)
    df["date"] = pd.to_datetime(df["date"]).dt.date
    integer_columns = [
        "followers_snapshot",
        "total_likes",
        "video_count",
        "views",
        "likes",
        "comments",
        "shares",
        "engagement",
    ]
    for column in integer_columns:
        df[column] = pd.to_numeric(df[column], errors="coerce").fillna(0).astype(int)
    df["engagement_rate"] = pd.to_numeric(df["engagement_rate"], errors="coerce").fillna(0.0).astype(float)
    return df


async def _read_media_rows(
    session: AsyncSession,
    *,
    start_date: date,
    end_date: date,
) -> pd.DataFrame:
    query = (
        select(
            TikTokMediaInsights.date.label("date"),
            TikTokMediaInsights.video_id.label("video_id"),
            TikTokMediaInsights.created_at.label("created_at"),
            TikTokMediaInsights.description.label("description"),
            TikTokMediaInsights.permalink.label("permalink"),
            TikTokMediaInsights.cover_image_url.label("cover_image_url"),
            TikTokMediaInsights.duration.label("duration"),
            TikTokMediaInsights.views.label("views"),
            TikTokMediaInsights.likes.label("likes"),
            TikTokMediaInsights.comments.label("comments"),
            TikTokMediaInsights.shares.label("shares"),
            TikTokMediaInsights.engagement.label("engagement"),
            TikTokMediaInsights.engagement_rate.label("engagement_rate"),
        )
        .where(TikTokMediaInsights.date.between(start_date, end_date))
        .order_by(TikTokMediaInsights.date, TikTokMediaInsights.video_id)
    )
    rows = (await session.execute(query)).fetchall()
    if not rows:
        return pd.DataFrame()

    df = pd.DataFrame(rows)
    df["date"] = pd.to_datetime(df["date"]).dt.date
    df["created_at"] = pd.to_datetime(df["created_at"], errors="coerce")
    for column in ["duration", "views", "likes", "comments", "shares", "engagement"]:
        df[column] = pd.to_numeric(df[column], errors="coerce").fillna(0).astype(int)
    df["engagement_rate"] = pd.to_numeric(df["engagement_rate"], errors="coerce").fillna(0.0).astype(float)
    for column in ["video_id", "description", "permalink", "cover_image_url"]:
        df[column] = df[column].fillna("").astype(str)
    return df
