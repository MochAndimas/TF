"""Youtube analytics database reads."""

from __future__ import annotations

from datetime import date

import pandas as pd
from sqlalchemy import select
from sqlalchemy.ext.asyncio import AsyncSession

from app.db.models.external_api import YouTubeDailyInsight, YouTubeMediaInsight


async def _read_daily_rows(
    session: AsyncSession,
    *,
    start_date: date,
    end_date: date,
) -> pd.DataFrame:
    query = (
        select(
            YouTubeDailyInsight.date.label("date"),
            YouTubeDailyInsight.views.label("views"),
            YouTubeDailyInsight.watch_hours.label("watch_hours"),
            YouTubeDailyInsight.subscribers_gained.label("subscribers_gained"),
            YouTubeDailyInsight.subscribers_lost.label("subscribers_lost"),
            YouTubeDailyInsight.net_subscribers.label("net_subscribers"),
            YouTubeDailyInsight.likes.label("likes"),
            YouTubeDailyInsight.comments.label("comments"),
            YouTubeDailyInsight.shares.label("shares"),
            YouTubeDailyInsight.average_view_duration.label("average_view_duration"),
        )
        .where(YouTubeDailyInsight.date.between(start_date, end_date))
        .order_by(YouTubeDailyInsight.date)
    )
    rows = (await session.execute(query)).fetchall()
    if not rows:
        return pd.DataFrame()

    df = pd.DataFrame(rows)
    df["date"] = pd.to_datetime(df["date"]).dt.date
    for column in [
        "views",
        "subscribers_gained",
        "subscribers_lost",
        "net_subscribers",
        "likes",
        "comments",
        "shares",
    ]:
        df[column] = pd.to_numeric(df[column], errors="coerce").fillna(0).astype(int)
    for column in ["watch_hours", "average_view_duration"]:
        df[column] = pd.to_numeric(df[column], errors="coerce").fillna(0.0).astype(float)
    df["total_engagement"] = df[["likes", "comments", "shares"]].sum(axis=1)
    return df


async def _read_media_rows(
    session: AsyncSession,
    *,
    start_date: date,
    end_date: date,
) -> pd.DataFrame:
    query = (
        select(
            YouTubeMediaInsight.date.label("date"),
            YouTubeMediaInsight.video_id.label("video_id"),
            YouTubeMediaInsight.title.label("title"),
            YouTubeMediaInsight.published_at.label("published_at"),
            YouTubeMediaInsight.content_type.label("content_type"),
            YouTubeMediaInsight.thumbnail_url.label("thumbnail_url"),
            YouTubeMediaInsight.permalink.label("permalink"),
            YouTubeMediaInsight.views.label("views"),
            YouTubeMediaInsight.watch_hours.label("watch_hours"),
            YouTubeMediaInsight.average_view_percentage.label("average_view_percentage"),
            YouTubeMediaInsight.likes.label("likes"),
            YouTubeMediaInsight.comments.label("comments"),
            YouTubeMediaInsight.shares.label("shares"),
            YouTubeMediaInsight.subscribers_gained.label("subscribers_gained"),
        )
        .where(YouTubeMediaInsight.date.between(start_date, end_date))
        .order_by(YouTubeMediaInsight.date, YouTubeMediaInsight.video_id)
    )
    rows = (await session.execute(query)).fetchall()
    if not rows:
        return pd.DataFrame()

    df = pd.DataFrame(rows)
    df["date"] = pd.to_datetime(df["date"]).dt.date
    df["published_at"] = pd.to_datetime(df["published_at"], errors="coerce")
    for column in ["views", "likes", "comments", "shares", "subscribers_gained"]:
        df[column] = pd.to_numeric(df[column], errors="coerce").fillna(0).astype(int)
    for column in ["watch_hours", "average_view_percentage"]:
        df[column] = pd.to_numeric(df[column], errors="coerce").fillna(0.0).astype(float)
    for column in ["video_id", "title", "content_type", "thumbnail_url", "permalink"]:
        df[column] = df[column].fillna("").astype(str)
    df["total_engagement"] = df[["likes", "comments", "shares"]].sum(axis=1)
    return df
