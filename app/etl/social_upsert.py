"""Upsert social analytics data using existing SQLite conflict rules."""

from sqlalchemy.dialects.sqlite import insert as sqlite_insert
from sqlalchemy.ext.asyncio import AsyncSession

from app.db.models.external_api import (InstagramInsights, InstagramMediaInsights,
    FacebookPageInsights, FacebookPageMediaInsights, TikTokInsights, TikTokMediaInsights,
    YouTubeDailyInsight, YouTubeMediaInsight)
from app.etl.load_common import _iter_row_chunks


async def upsert_instagram_insights_rows(session: AsyncSession, rows: list[dict]) -> None:
    """Upsert rows into ``instagram_insights`` using date as business key."""
    if not rows:
        return

    columns_per_row = len(rows[0])
    for chunk in _iter_row_chunks(rows, columns_per_row):
        insert_stmt = sqlite_insert(InstagramInsights).values(chunk)
        upsert_stmt = insert_stmt.on_conflict_do_update(
            index_elements=["date"],
            set_={
                "total_followers": insert_stmt.excluded.total_followers,
                "new_followers": insert_stmt.excluded.new_followers,
                "unfollowers": insert_stmt.excluded.unfollowers,
                "total_engagement": insert_stmt.excluded.total_engagement,
                "likes": insert_stmt.excluded.likes,
                "comments": insert_stmt.excluded.comments,
                "shares": insert_stmt.excluded.shares,
                "saves": insert_stmt.excluded.saves,
                "pull_date": insert_stmt.excluded.pull_date,
            },
        )
        await session.execute(upsert_stmt)


async def upsert_tiktok_insights_rows(session: AsyncSession, rows: list[dict]) -> None:
    """Upsert rows into ``tiktok_insights`` using date as business key."""
    if not rows:
        return

    columns_per_row = len(rows[0])
    for chunk in _iter_row_chunks(rows, columns_per_row):
        insert_stmt = sqlite_insert(TikTokInsights).values(chunk)
        upsert_stmt = insert_stmt.on_conflict_do_update(
            index_elements=["date"],
            set_={
                "followers_snapshot": insert_stmt.excluded.followers_snapshot,
                "total_likes": insert_stmt.excluded.total_likes,
                "video_count": insert_stmt.excluded.video_count,
                "views": insert_stmt.excluded.views,
                "likes": insert_stmt.excluded.likes,
                "comments": insert_stmt.excluded.comments,
                "shares": insert_stmt.excluded.shares,
                "engagement": insert_stmt.excluded.engagement,
                "engagement_rate": insert_stmt.excluded.engagement_rate,
                "pull_date": insert_stmt.excluded.pull_date,
            },
        )
        await session.execute(upsert_stmt)


async def upsert_tiktok_media_insights_rows(session: AsyncSession, rows: list[dict]) -> None:
    """Upsert rows into ``tiktok_media_insights`` using video_id as business key."""
    if not rows:
        return

    columns_per_row = len(rows[0])
    for chunk in _iter_row_chunks(rows, columns_per_row):
        insert_stmt = sqlite_insert(TikTokMediaInsights).values(chunk)
        upsert_stmt = insert_stmt.on_conflict_do_update(
            index_elements=["video_id"],
            set_={
                "date": insert_stmt.excluded.date,
                "created_at": insert_stmt.excluded.created_at,
                "description": insert_stmt.excluded.description,
                "permalink": insert_stmt.excluded.permalink,
                "cover_image_url": insert_stmt.excluded.cover_image_url,
                "duration": insert_stmt.excluded.duration,
                "views": insert_stmt.excluded.views,
                "likes": insert_stmt.excluded.likes,
                "comments": insert_stmt.excluded.comments,
                "shares": insert_stmt.excluded.shares,
                "engagement": insert_stmt.excluded.engagement,
                "engagement_rate": insert_stmt.excluded.engagement_rate,
                "pull_date": insert_stmt.excluded.pull_date,
            },
        )
        await session.execute(upsert_stmt)


async def upsert_youtube_daily_insight_rows(session: AsyncSession, rows: list[dict]) -> None:
    """Upsert rows into ``youtube_daily_insight`` using date as business key."""
    if not rows:
        return

    columns_per_row = len(rows[0])
    for chunk in _iter_row_chunks(rows, columns_per_row):
        insert_stmt = sqlite_insert(YouTubeDailyInsight).values(chunk)
        upsert_stmt = insert_stmt.on_conflict_do_update(
            index_elements=["date"],
            set_={
                "views": insert_stmt.excluded.views,
                "watch_hours": insert_stmt.excluded.watch_hours,
                "subscribers_gained": insert_stmt.excluded.subscribers_gained,
                "subscribers_lost": insert_stmt.excluded.subscribers_lost,
                "net_subscribers": insert_stmt.excluded.net_subscribers,
                "likes": insert_stmt.excluded.likes,
                "comments": insert_stmt.excluded.comments,
                "shares": insert_stmt.excluded.shares,
                "average_view_duration": insert_stmt.excluded.average_view_duration,
                "pull_date": insert_stmt.excluded.pull_date,
            },
        )
        await session.execute(upsert_stmt)


async def upsert_youtube_media_insight_rows(session: AsyncSession, rows: list[dict]) -> None:
    """Upsert rows into ``youtube_media_insight`` using video ID as business key."""
    if not rows:
        return

    columns_per_row = len(rows[0])
    for chunk in _iter_row_chunks(rows, columns_per_row):
        insert_stmt = sqlite_insert(YouTubeMediaInsight).values(chunk)
        upsert_stmt = insert_stmt.on_conflict_do_update(
            index_elements=["video_id"],
            set_={
                "date": insert_stmt.excluded.date,
                "title": insert_stmt.excluded.title,
                "published_at": insert_stmt.excluded.published_at,
                "content_type": insert_stmt.excluded.content_type,
                "thumbnail_url": insert_stmt.excluded.thumbnail_url,
                "permalink": insert_stmt.excluded.permalink,
                "views": insert_stmt.excluded.views,
                "watch_hours": insert_stmt.excluded.watch_hours,
                "average_view_percentage": insert_stmt.excluded.average_view_percentage,
                "likes": insert_stmt.excluded.likes,
                "comments": insert_stmt.excluded.comments,
                "shares": insert_stmt.excluded.shares,
                "subscribers_gained": insert_stmt.excluded.subscribers_gained,
                "pull_date": insert_stmt.excluded.pull_date,
            },
        )
        await session.execute(upsert_stmt)


async def upsert_instagram_media_insights_rows(session: AsyncSession, rows: list[dict]) -> None:
    """Upsert rows into ``instagram_media_insights`` using media_id as business key."""
    if not rows:
        return

    columns_per_row = len(rows[0])
    for chunk in _iter_row_chunks(rows, columns_per_row):
        insert_stmt = sqlite_insert(InstagramMediaInsights).values(chunk)
        upsert_stmt = insert_stmt.on_conflict_do_update(
            index_elements=["media_id"],
            set_={
                "date": insert_stmt.excluded.date,
                "media_type": insert_stmt.excluded.media_type,
                "media_product_type": insert_stmt.excluded.media_product_type,
                "timestamp": insert_stmt.excluded.timestamp,
                "caption": insert_stmt.excluded.caption,
                "permalink": insert_stmt.excluded.permalink,
                "media_url": insert_stmt.excluded.media_url,
                "thumbnail_url": insert_stmt.excluded.thumbnail_url,
                "likes": insert_stmt.excluded.likes,
                "comments": insert_stmt.excluded.comments,
                "shares": insert_stmt.excluded.shares,
                "saves": insert_stmt.excluded.saves,
                "reach": insert_stmt.excluded.reach,
                "views": insert_stmt.excluded.views,
                "reels_watch_time": insert_stmt.excluded.reels_watch_time,
                "reels_avg_watch_time": insert_stmt.excluded.reels_avg_watch_time,
                "profile_visits": insert_stmt.excluded.profile_visits,
                "follows": insert_stmt.excluded.follows,
                "total_engagement": insert_stmt.excluded.total_engagement,
                "pull_date": insert_stmt.excluded.pull_date,
            },
        )
        await session.execute(upsert_stmt)


async def upsert_facebook_page_insights_rows(session: AsyncSession, rows: list[dict]) -> None:
    """Upsert rows into ``facebook_page_insights`` using page_id and date."""
    if not rows:
        return

    columns_per_row = len(rows[0])
    for chunk in _iter_row_chunks(rows, columns_per_row):
        insert_stmt = sqlite_insert(FacebookPageInsights).values(chunk)
        upsert_stmt = insert_stmt.on_conflict_do_update(
            index_elements=["page_id", "date"],
            set_={
                "page_fans": insert_stmt.excluded.page_fans,
                "page_fan_adds": insert_stmt.excluded.page_fan_adds,
                "page_fan_removes": insert_stmt.excluded.page_fan_removes,
                "page_impressions": insert_stmt.excluded.page_impressions,
                "page_impressions_unique": insert_stmt.excluded.page_impressions_unique,
                "page_impressions_paid": insert_stmt.excluded.page_impressions_paid,
                "page_impressions_organic_v2": insert_stmt.excluded.page_impressions_organic_v2,
                "page_post_engagements": insert_stmt.excluded.page_post_engagements,
                "reaction_like": insert_stmt.excluded.reaction_like,
                "reaction_love": insert_stmt.excluded.reaction_love,
                "reaction_wow": insert_stmt.excluded.reaction_wow,
                "reaction_haha": insert_stmt.excluded.reaction_haha,
                "reaction_sorry": insert_stmt.excluded.reaction_sorry,
                "reaction_anger": insert_stmt.excluded.reaction_anger,
                "page_video_views": insert_stmt.excluded.page_video_views,
                "page_video_view_time": insert_stmt.excluded.page_video_view_time,
                "page_views_total": insert_stmt.excluded.page_views_total,
                "pull_date": insert_stmt.excluded.pull_date,
            },
        )
        await session.execute(upsert_stmt)


async def upsert_facebook_page_media_insights_rows(session: AsyncSession, rows: list[dict]) -> None:
    """Upsert rows into ``facebook_page_media_insights`` using post_id as business key."""
    if not rows:
        return

    columns_per_row = len(rows[0])
    for chunk in _iter_row_chunks(rows, columns_per_row):
        insert_stmt = sqlite_insert(FacebookPageMediaInsights).values(chunk)
        upsert_stmt = insert_stmt.on_conflict_do_update(
            index_elements=["post_id"],
            set_={
                "page_id": insert_stmt.excluded.page_id,
                "date": insert_stmt.excluded.date,
                "post_type": insert_stmt.excluded.post_type,
                "status_type": insert_stmt.excluded.status_type,
                "created_time": insert_stmt.excluded.created_time,
                "message": insert_stmt.excluded.message,
                "permalink_url": insert_stmt.excluded.permalink_url,
                "full_picture": insert_stmt.excluded.full_picture,
                "likes": insert_stmt.excluded.likes,
                "comments": insert_stmt.excluded.comments,
                "shares": insert_stmt.excluded.shares,
                "reaction_like": insert_stmt.excluded.reaction_like,
                "reaction_love": insert_stmt.excluded.reaction_love,
                "reaction_wow": insert_stmt.excluded.reaction_wow,
                "reaction_haha": insert_stmt.excluded.reaction_haha,
                "reaction_sorry": insert_stmt.excluded.reaction_sorry,
                "reaction_anger": insert_stmt.excluded.reaction_anger,
                "post_media_view": insert_stmt.excluded.post_media_view,
                "post_clicks": insert_stmt.excluded.post_clicks,
                "post_video_views": insert_stmt.excluded.post_video_views,
                "post_video_view_time": insert_stmt.excluded.post_video_view_time,
                "post_video_avg_time_watched": insert_stmt.excluded.post_video_avg_time_watched,
                "post_video_length": insert_stmt.excluded.post_video_length,
                "total_engagement": insert_stmt.excluded.total_engagement,
                "pull_date": insert_stmt.excluded.pull_date,
            },
        )
        await session.execute(upsert_stmt)


