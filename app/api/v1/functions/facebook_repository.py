"""Facebook analytics database reads."""

from __future__ import annotations

from datetime import date

import pandas as pd
from sqlalchemy import select
from sqlalchemy.ext.asyncio import AsyncSession

from app.db.models.external_api import FacebookPageInsights, FacebookPageMediaInsights
from app.api.v1.functions.facebook_payloads import DAILY_REACTION_COLUMNS, _safe_percentage


async def _read_daily_rows(
    session: AsyncSession,
    *,
    start_date: date,
    end_date: date,
) -> pd.DataFrame:
    query = (
        select(
            FacebookPageInsights.date.label("date"),
            FacebookPageInsights.page_fans.label("page_fans"),
            FacebookPageInsights.page_fan_adds.label("page_fan_adds"),
            FacebookPageInsights.page_fan_removes.label("page_fan_removes"),
            FacebookPageInsights.page_impressions_organic_v2.label("organic_impressions"),
            FacebookPageInsights.page_post_engagements.label("post_engagements"),
            FacebookPageInsights.reaction_like.label("reaction_like"),
            FacebookPageInsights.reaction_love.label("reaction_love"),
            FacebookPageInsights.reaction_wow.label("reaction_wow"),
            FacebookPageInsights.reaction_haha.label("reaction_haha"),
            FacebookPageInsights.reaction_sorry.label("reaction_sorry"),
            FacebookPageInsights.reaction_anger.label("reaction_anger"),
            FacebookPageInsights.page_video_views.label("video_views"),
            FacebookPageInsights.page_video_view_time.label("video_view_time"),
            FacebookPageInsights.page_views_total.label("page_views"),
        )
        .where(FacebookPageInsights.date.between(start_date, end_date))
        .order_by(FacebookPageInsights.date)
    )
    rows = (await session.execute(query)).fetchall()
    if not rows:
        return pd.DataFrame()
    df = pd.DataFrame(rows)
    df["date"] = pd.to_datetime(df["date"]).dt.date
    metric_columns = [
        "page_fans",
        "page_fan_adds",
        "page_fan_removes",
        "organic_impressions",
        "post_engagements",
        *DAILY_REACTION_COLUMNS,
        "video_views",
        "video_view_time",
        "page_views",
    ]
    for column in metric_columns:
        df[column] = pd.to_numeric(df[column], errors="coerce").fillna(0).astype(int)
    df["net_followers"] = df["page_fan_adds"] - df["page_fan_removes"]
    df["total_reactions"] = df[DAILY_REACTION_COLUMNS].sum(axis=1)
    df["engagement_rate"] = df.apply(
        lambda row: _safe_percentage(float(row["post_engagements"]), float(row["page_fans"])),
        axis=1,
    )
    return df


async def _read_media_rows(
    session: AsyncSession,
    *,
    start_date: date,
    end_date: date,
) -> pd.DataFrame:
    query = (
        select(
            FacebookPageMediaInsights.date.label("date"),
            FacebookPageMediaInsights.post_id.label("post_id"),
            FacebookPageMediaInsights.post_type.label("post_type"),
            FacebookPageMediaInsights.created_time.label("created_time"),
            FacebookPageMediaInsights.message.label("message"),
            FacebookPageMediaInsights.permalink_url.label("permalink_url"),
            FacebookPageMediaInsights.comments.label("comments"),
            FacebookPageMediaInsights.shares.label("shares"),
            FacebookPageMediaInsights.reaction_like.label("reaction_like"),
            FacebookPageMediaInsights.reaction_love.label("reaction_love"),
            FacebookPageMediaInsights.reaction_wow.label("reaction_wow"),
            FacebookPageMediaInsights.reaction_haha.label("reaction_haha"),
            FacebookPageMediaInsights.reaction_sorry.label("reaction_sorry"),
            FacebookPageMediaInsights.reaction_anger.label("reaction_anger"),
            FacebookPageMediaInsights.post_clicks.label("post_clicks"),
            FacebookPageMediaInsights.post_media_view.label("post_media_view"),
            FacebookPageMediaInsights.post_video_views.label("post_video_views"),
            FacebookPageMediaInsights.post_video_view_time.label("post_video_view_time"),
            FacebookPageMediaInsights.post_video_avg_time_watched.label("post_video_avg_time_watched"),
            FacebookPageMediaInsights.post_video_length.label("post_video_length"),
            FacebookPageMediaInsights.total_engagement.label("total_engagement"),
        )
        .where(FacebookPageMediaInsights.date.between(start_date, end_date))
        .order_by(FacebookPageMediaInsights.date, FacebookPageMediaInsights.post_id)
    )
    rows = (await session.execute(query)).fetchall()
    if not rows:
        return pd.DataFrame()
    df = pd.DataFrame(rows)
    df["date"] = pd.to_datetime(df["date"]).dt.date
    df["created_time"] = pd.to_datetime(df["created_time"], errors="coerce")
    metric_columns = [
        "comments",
        "shares",
        *DAILY_REACTION_COLUMNS,
        "post_clicks",
        "post_media_view",
        "post_video_views",
        "post_video_view_time",
        "post_video_avg_time_watched",
        "post_video_length",
        "total_engagement",
    ]
    for column in metric_columns:
        df[column] = pd.to_numeric(df[column], errors="coerce").fillna(0).astype(int)
    for column in ["post_id", "post_type", "message", "permalink_url"]:
        df[column] = df[column].fillna("").astype(str)
    df["post_type"] = df["post_type"].str.strip().str.upper().replace("", "UNKNOWN")
    df["total_reactions"] = df[DAILY_REACTION_COLUMNS].sum(axis=1)
    df["engagement_rate"] = df.apply(
        lambda row: _safe_percentage(float(row["total_engagement"]), float(row["post_media_view"])),
        axis=1,
    )
    return df
