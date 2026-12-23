"""Load utilities for external API pipelines."""

from __future__ import annotations

from datetime import date, datetime

import pandas as pd
from sqlalchemy import func, case, delete, literal, select, union_all
from sqlalchemy.dialects.sqlite import insert as sqlite_insert
from sqlalchemy.ext.asyncio import AsyncSession

from app.etl import deposit_load as _deposit_load
from app.etl.deposit_load import (  # noqa: F401 - preserve existing import paths
    _optional_float,
    build_first_deposit_rows,
    delete_first_deposit_rows_in_window,
    delete_first_deposit_ba_rows_in_window,
    build_ms_deposit_rows,
    delete_ms_deposit_rows_in_window,
)
from app.etl.aggregate_load import (  # noqa: F401 - preserve existing import paths
    _build_deposit_aggregate_rows,
    build_all_depo_rows,
    _upsert_daily_aggregate_rows,
    upsert_all_depo_rows,
    build_first_depo_rows,
    upsert_first_depo_rows,
    build_all_subscription_rows,
    upsert_all_subscription_rows,
    build_first_subs_rows,
    upsert_first_subs_rows,
    build_data_socmed_rows,
    upsert_data_socmed_rows,
)
from app.etl.load_common import (  # noqa: F401 - preserve existing import paths
    _normalize_sql_value, _iter_row_chunks, _optional_int, SQLITE_MAX_VARIABLES, SQLITE_VARIABLE_HEADROOM,
)
from app.etl.install_load import (  # noqa: F401 - preserve existing import paths
    build_apple_install_rows, build_play_console_install_rows,
    upsert_apple_install_rows, upsert_play_console_install_rows,
    delete_apple_install_rows_in_window, delete_play_console_install_rows_in_window,
)
from app.etl.social_upsert import (  # noqa: F401 - preserve existing import paths
    upsert_instagram_insights_rows, upsert_instagram_media_insights_rows,
    upsert_facebook_page_insights_rows, upsert_facebook_page_media_insights_rows,
    upsert_tiktok_insights_rows, upsert_tiktok_media_insights_rows,
    upsert_youtube_daily_insight_rows, upsert_youtube_media_insight_rows,
)
from app.etl.social_load import (  # noqa: F401 - preserve existing import paths
    build_instagram_insights_rows, build_instagram_media_insights_rows,
    build_facebook_page_insights_rows, build_facebook_page_media_insights_rows,
    build_tiktok_insights_rows, build_tiktok_media_insights_rows,
    build_youtube_daily_insight_rows, build_youtube_media_insight_rows,
)

from app.db.models.gpt_ads import GptAdsDaily
from app.db.models.external_api import (
    AllDepo,
    FirstDepo,
    AllSubscription,
    FirstSubs,
    DataSocmed,
    AppleInstall,
    Campaign,
    DataDepo,
    DataDepoBa,
    DataMsDeposit,
    DailyRegister,
    FacebookAds,
    FacebookPageInsights,
    FacebookPageMediaInsights,
    Ga4DailyMetrics,
    GoogleAds,
    InstagramInsights,
    InstagramMediaInsights,
    PlayConsoleInstallMetrics,
    RegisUtmDaily,
    TikTokAds,
    TikTokInsights,
    TikTokMediaInsights,
    YouTubeDailyInsight,
    YouTubeMediaInsight,
)


async def rebuild_unique_campaign(session: AsyncSession) -> str:
    """Rebuild campaign dimension table from all ads fact tables.

    Args:
        session (AsyncSession): Active database session.

    Returns:
        str: Human-readable ETL status message.
    """
    campaign_union = union_all(
        select(GoogleAds.campaign_id, GoogleAds.campaign_name),
        select(FacebookAds.campaign_id, FacebookAds.campaign_name),
        select(TikTokAds.campaign_id, TikTokAds.campaign_name),
        select(GptAdsDaily.campaign_id, GptAdsDaily.campaign_name).where(
            GptAdsDaily.report_level == "campaign"
        ),
    ).subquery()

    query = select(
        campaign_union.c.campaign_id.distinct().label("campaign_id"),
        campaign_union.c.campaign_name,
        case(
            (campaign_union.c.campaign_name.like("GG%"), "google_ads"),
            (campaign_union.c.campaign_name.like("FB%"), "facebook_ads"),
            (campaign_union.c.campaign_name.like("TT%"), "tiktok_ads"),
            (campaign_union.c.campaign_name.like("GPT%"), "chatgpt"),
            else_="unknown",
        ).label("ad_source"),
        case(
            (campaign_union.c.campaign_name.like("%- UA -%"), "user_acquisition"),
            (campaign_union.c.campaign_name.like("%- BA -%"), "brand_awareness"),
            (campaign_union.c.campaign_name.like("%- RM -%"), "remarketing"),
            else_="unknown",
        ).label("ad_type"),
        literal(datetime.now()).label("created_at"),
    )

    result = await session.execute(query)
    rows = [dict(row._mapping) for row in result.fetchall()]
    if not rows:
        return "No data found from source."

    insert_stmt = sqlite_insert(Campaign).values(rows)
    upsert_stmt = insert_stmt.on_conflict_do_update(
        index_elements=["campaign_id"],
        set_={
            "campaign_name": insert_stmt.excluded.campaign_name,
            "ad_source": insert_stmt.excluded.ad_source,
            "ad_type": insert_stmt.excluded.ad_type,
            "created_at": insert_stmt.excluded.created_at,
        },
    )
    await session.execute(upsert_stmt)
    await session.commit()

    return "Data is being updated!"


def build_ads_rows(df: pd.DataFrame, pull_date: date) -> list[dict]:
    """Convert normalized ads dataframe into insert dictionaries.

    Args:
        df (pd.DataFrame): Validated ads dataframe.
        pull_date (date): ETL pull date stamped on loaded rows.

    Returns:
        list[dict]: Ads-table-compatible payload rows.
    """
    rows = []
    for _, row in df.iterrows():
        rows.append(
            {
                "date": row["date"],
                "campaign_id": row["campaign_id"],
                "campaign_name": row["campaign_name"],
                "ad_group": row["ad_group"],
                "ad_name": row["ad_name"],
                "cost": row["cost"],
                "impressions": row["impressions"],
                "clicks": row["clicks"],
                "leads": row["leads"],
                "pull_date": pull_date,
            }
        )
    return rows


def build_ga4_rows(df: pd.DataFrame, pull_date: date) -> list[dict]:
    """Convert normalized GA4 dataframe into insert dictionaries.

    Args:
        df (pd.DataFrame): Validated GA4 dataframe at ``date + source`` grain.
        pull_date (date): ETL pull date stamped on loaded rows.

    Returns:
        list[dict]: ``ga4_daily_metrics``-compatible payload rows.
    """
    rows = []
    for _, row in df.iterrows():
        rows.append(
            {
                "date": row["date"],
                "source": row["source"],
                "daily_active_users": row["daily_active_users"],
                "monthly_active_users": row["monthly_active_users"],
                "active_users": row["active_users"],
                "pull_date": pull_date,
            }
        )
    return rows


def build_daily_register_rows(df: pd.DataFrame, pull_date: date) -> list[dict]:
    """Convert normalized daily register rows into insert dictionaries."""
    rows = []
    for _, row in df.iterrows():
        rows.append(
            {
                "date": row["date"],
                "campaign_id": row["campaign_id"],
                "tag_name": row["tag_name"],
                "total_regis": int(row["total_regis"]),
                "pull_date": pull_date,
            }
        )
    return rows


def build_regis_utm_daily_rows(df: pd.DataFrame, pull_date: date) -> list[dict]:
    """Convert All Regis daily source totals into SQLite upsert rows."""
    return [
        {
            "date": row["date"],
            "source": row["source"],
            "value": int(row["value"]),
            "pull_date": pull_date,
        }
        for _, row in df.iterrows()
    ]


def _infer_ad_type_from_campaign_name(campaign_name: str) -> str:
    """Infer campaign objective label from naming convention when available."""
    normalized_name = str(campaign_name or "").upper()
    if "- UA -" in normalized_name:
        return "user_acquisition"
    if "- BA -" in normalized_name:
        return "brand_awareness"
    if "- RM -" in normalized_name:
        return "remarketing"
    return "unknown"


async def _ensure_campaign_rows_for_ads(
    session: AsyncSession,
    model_cls,
    rows: list[dict],
) -> None:
    """Create missing campaign dimension rows before ads facts are inserted."""
    if not rows:
        return

    campaign_payloads: dict[str, dict] = {}
    source_name = getattr(model_cls, "__tablename__", "unknown")
    now = datetime.now()

    for row in rows:
        campaign_id = str(row.get("campaign_id") or "").strip()
        if not campaign_id:
            continue
        campaign_name = str(row.get("campaign_name") or "").strip() or f"Unknown Campaign {campaign_id}"
        campaign_payloads[campaign_id] = {
            "campaign_id": campaign_id,
            "campaign_name": campaign_name,
            "ad_source": source_name,
            "ad_type": _infer_ad_type_from_campaign_name(campaign_name),
            "created_at": now,
        }

    if not campaign_payloads:
        return

    campaign_ids = set(campaign_payloads)
    existing = await session.execute(
        select(Campaign.campaign_id).where(Campaign.campaign_id.in_(campaign_ids))
    )
    existing_ids = set(existing.scalars().all())
    missing_rows = [
        campaign_payloads[campaign_id]
        for campaign_id in sorted(campaign_ids - existing_ids)
    ]
    if not missing_rows:
        return

    insert_stmt = sqlite_insert(Campaign).values(missing_rows)
    upsert_stmt = insert_stmt.on_conflict_do_nothing(index_elements=["campaign_id"])
    await session.execute(upsert_stmt)


async def upsert_ads_rows(session: AsyncSession, model_cls, rows: list[dict]) -> None:
    """Upsert rows into ads fact table using ads business key.

    Args:
        session (AsyncSession): Active database session.
        model_cls: Target ads SQLAlchemy model (`GoogleAds`/`FacebookAds`/`TikTokAds`).
        rows (list[dict]): Prepared ads payload rows.

    Returns:
        None: Writes data as side effect.
    """
    if not rows:
        return
    await _ensure_campaign_rows_for_ads(session=session, model_cls=model_cls, rows=rows)
    columns_per_row = len(rows[0])
    for chunk in _iter_row_chunks(rows, columns_per_row):
        insert_stmt = sqlite_insert(model_cls).values(chunk)
        upsert_stmt = insert_stmt.on_conflict_do_update(
            index_elements=["date", "campaign_id", "ad_group", "ad_name"],
            set_={
                "campaign_name": insert_stmt.excluded.campaign_name,
                "cost": insert_stmt.excluded.cost,
                "impressions": insert_stmt.excluded.impressions,
                "clicks": insert_stmt.excluded.clicks,
                "leads": insert_stmt.excluded.leads,
                "pull_date": insert_stmt.excluded.pull_date,
            },
        )
        await session.execute(upsert_stmt)


async def delete_rows_in_date_window(
    session: AsyncSession,
    model_cls,
    *,
    window_start: date,
    window_end: date,
) -> int:
    """Delete rows from a date-grained fact table inside a selected window."""
    result = await session.execute(
        delete(model_cls).where(model_cls.date.between(window_start, window_end))
    )
    return int(result.rowcount or 0)


async def upsert_ga4_rows(session: AsyncSession, rows: list[dict]) -> None:
    """Upsert rows into ``ga4_daily_metrics`` using GA4 business key.

    Args:
        session (AsyncSession): Active database session.
        rows (list[dict]): Prepared GA4 payload rows.

    Returns:
        None: Writes data as side effect.
    """
    if not rows:
        return
    columns_per_row = len(rows[0])
    for chunk in _iter_row_chunks(rows, columns_per_row):
        insert_stmt = sqlite_insert(Ga4DailyMetrics).values(chunk)
        upsert_stmt = insert_stmt.on_conflict_do_update(
            index_elements=["date", "source"],
            set_={
                "daily_active_users": insert_stmt.excluded.daily_active_users,
                "monthly_active_users": insert_stmt.excluded.monthly_active_users,
                "active_users": insert_stmt.excluded.active_users,
                "pull_date": insert_stmt.excluded.pull_date,
            },
        )
        await session.execute(upsert_stmt)


async def upsert_daily_register_rows(session: AsyncSession, rows: list[dict]) -> None:
    """Upsert rows into ``daily_register`` using date, campaign, and tag key."""
    if not rows:
        return

    await _ensure_campaign_rows_for_deposits(
        session=session,
        campaign_ids={str(row["campaign_id"]).strip() or "-" for row in rows},
    )
    columns_per_row = len(rows[0])
    for chunk in _iter_row_chunks(rows, columns_per_row):
        insert_stmt = sqlite_insert(DailyRegister).values(chunk)
        upsert_stmt = insert_stmt.on_conflict_do_update(
            index_elements=["date", "campaign_id", "tag_name"],
            set_={
                "total_regis": insert_stmt.excluded.total_regis,
                "pull_date": insert_stmt.excluded.pull_date,
            },
        )
        await session.execute(upsert_stmt)


async def upsert_regis_utm_daily_rows(session: AsyncSession, rows: list[dict]) -> None:
    """Upsert All Regis totals using the date/source business key."""
    if not rows:
        return
    columns_per_row = len(rows[0])
    for chunk in _iter_row_chunks(rows, columns_per_row):
        insert_stmt = sqlite_insert(RegisUtmDaily).values(chunk)
        upsert_stmt = insert_stmt.on_conflict_do_update(
            index_elements=["date", "source"],
            set_={
                "value": insert_stmt.excluded.value,
                "pull_date": insert_stmt.excluded.pull_date,
            },
        )
        await session.execute(upsert_stmt)


async def _ensure_campaign_rows_for_deposits(session: AsyncSession, campaign_ids: set[str]) -> None:
    """Create placeholder campaign dimension rows for unknown deposit IDs.

    ``DataDepo.campaign_id`` has a foreign-key dependency on ``campaign``.
    First-deposit payloads may contain blank or previously unseen campaign IDs,
    so this helper ensures ETL loads do not fail just because the campaign
    dimension has not been rebuilt yet.

    Args:
        session (AsyncSession): Active database session.
        campaign_ids (set[str]): Unique campaign identifiers referenced by the
            first-deposit payload prepared for upsert.

    Returns:
        None: Inserts missing placeholder campaign rows as a side effect.
    """
    normalized_ids = {str(campaign_id).strip() or "-" for campaign_id in campaign_ids}
    if not normalized_ids:
        return

    existing = await session.execute(
        select(Campaign.campaign_id).where(Campaign.campaign_id.in_(normalized_ids))
    )
    existing_ids = set(existing.scalars().all())
    missing_ids = normalized_ids - existing_ids
    if not missing_ids:
        return

    now = datetime.now()
    placeholder_rows = [
        {
            "campaign_id": campaign_id,
            "campaign_name": "Unknown Campaign" if campaign_id == "-" else f"Unknown Campaign {campaign_id}",
            "ad_source": "unknown",
            "ad_type": "unknown",
            "created_at": now,
        }
        for campaign_id in sorted(missing_ids)
    ]
    insert_stmt = sqlite_insert(Campaign).values(placeholder_rows)
    upsert_stmt = insert_stmt.on_conflict_do_nothing(index_elements=["campaign_id"])
    await session.execute(upsert_stmt)


async def upsert_first_deposit_rows(session: AsyncSession, rows: list[dict]) -> None:
    """Upsert first-deposit rows into ``data_depo`` using an idempotent key.

    The business key for this ETL is ``user_id + tanggal_regis + campaign_id``.
    Re-running the same window therefore updates existing records instead of
    creating duplicates, while still allowing revised values such as
    ``first_depo`` or ``user_status`` to overwrite older data.

    Args:
        session (AsyncSession): Active database session.
        rows (list[dict]): Prepared load payload generated from the normalized
            first-deposit dataframe.

    Returns:
        None: Writes rows into ``data_depo`` as a database side effect.
    """
    if not rows:
        return
    await _deposit_load.upsert_first_deposit_rows(
        session, rows, _ensure_campaign_rows_for_deposits=_ensure_campaign_rows_for_deposits,
        _iter_row_chunks=_iter_row_chunks, sqlite_insert=sqlite_insert, DataDepo=DataDepo,
    )


async def upsert_first_deposit_ba_rows(session: AsyncSession, rows: list[dict]) -> None:
    """Upsert BA first-deposit rows into ``data_depo_ba``."""
    if not rows:
        return
    await _deposit_load.upsert_first_deposit_ba_rows(
        session, rows, _ensure_campaign_rows_for_deposits=_ensure_campaign_rows_for_deposits,
        _iter_row_chunks=_iter_row_chunks, sqlite_insert=sqlite_insert, DataDepoBa=DataDepoBa,
    )


async def upsert_ms_deposit_rows(session: AsyncSession, rows: list[dict]) -> None:
    """Upsert MS1 deposit/activity rows into ``data_ms_deposit``."""
    if not rows:
        return
    await _deposit_load.upsert_ms_deposit_rows(
        session, rows, _ensure_campaign_rows_for_deposits=_ensure_campaign_rows_for_deposits,
        _iter_row_chunks=_iter_row_chunks, sqlite_insert=sqlite_insert, DataMsDeposit=DataMsDeposit,
    )
