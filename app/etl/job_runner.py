"""Shared ETL job runners for API-triggered and scheduler-triggered updates."""

from __future__ import annotations

import json
import logging
from collections.abc import Awaitable, Callable
from datetime import datetime, timedelta
from time import perf_counter
from typing import Any

from fastapi import HTTPException

from sqlalchemy import func, select

from app.db.models.external_api import (
    AllDepo,
    ToolsFixedCost,
    FirstDepo,
    AllSubscription,
    FirstSubs,
    DataSocmed,
    AppleInstall,
    Campaign,
    DailyRegister,
    DataDepo,
    DataDepoBa,
    DataMsDeposit,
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
from app.db.session import sqlite_async_session
from app.db.models.adjust import AdjustInstall
from app.etl.adjust.pipeline import process_callbacks
from app.etl.adjust.registry import count_callback_facts
from app.etl.gpt_ads.pipeline import run_gpt_ads
from app.etl.gpt_ads.config import resolve_gpt_ads_window
from app.db.models.ois import OisRegistration
from app.etl.ois.pipeline import run_ois
from app.db.models.ga4 import Ga4UserAcquisition
from app.etl.ga4.acquisition import run_acquisition
from app.db.models.gpt_ads import GptAdsDaily
from app.etl.load import rebuild_unique_campaign
from app.etl.pipelines import GoogleSheetApi
from app.etl.job_executors import (
    _run_ga4_daily_metrics,
    _run_daily_register,
    _run_regis_utm_daily,
    _run_instagram_insights,
    _run_instagram_media_insights,
    _run_tiktok_insights,
    _run_tiktok_media_insights,
    _run_youtube_daily_insight,
    _run_youtube_media_insight,
    _run_facebook_page_insights,
    _run_facebook_page_media_insights,
    _run_first_deposit,
    _run_ms_deposit,
    _run_app_first_deposit,
    _run_first_deposit_ba,
    _run_play_console_install_metrics,
    _run_apple_install,
    _run_apple_install_snapshot,
    _run_apple_report_request,
    _run_all_depo,
    _run_first_depo,
    _run_all_subscription,
    _run_first_subs,
    _run_data_socmed,
)
from app.etl.job_registry import (
    DEFAULT_SCHEDULED_SOURCES, SOURCE_MODELS, SOURCE_DATE_COLUMNS, create_pipeline_executors,
)
from app.etl.run_report import build_quality_report
from app.etl.tools_fixed_cost import resolve_tools_fixed_cost_window, run_tools_fixed_cost
from app.etl.transform import resolve_date_window
from app.utils.analytics_cache import clear_campaign_analytics_cache
from app.utils.etl_run_utils import (
    cleanup_stale_runs,
    complete_run,
    fail_run,
    mark_run_running,
    start_run,
)

logger = logging.getLogger(__name__)


PipelineExecutor = Callable[[GoogleSheetApi, Any, str, Any, Any, str], Awaitable[str]]


# These adapters intentionally remain here because they resolve runner globals
# that existing callers can patch. The remaining adapters live in job_executors.
async def _run_unique_campaign(
    _gsheet: GoogleSheetApi,
    session,
    _types: str,
    _start_date,
    _end_date,
    _run_id: str,
) -> str:
    return await rebuild_unique_campaign(session=session)


async def _run_google_ads(
    gsheet: GoogleSheetApi,
    session,
    types: str,
    start_date,
    end_date,
    run_id: str,
) -> str:
    return await gsheet.campaign_ads(
        types=types,
        range_name="'Google Ads Campaign'!A:I",
        start_date=start_date,
        end_date=end_date,
        session=session,
        classes=GoogleAds,
        run_id=run_id,
    )


async def _run_facebook_ads(
    gsheet: GoogleSheetApi,
    session,
    types: str,
    start_date,
    end_date,
    run_id: str,
) -> str:
    return await gsheet.campaign_ads(
        types=types,
        range_name="'Meta Ads Campaign'!A:I",
        start_date=start_date,
        end_date=end_date,
        session=session,
        classes=FacebookAds,
        run_id=run_id,
    )


async def _run_tiktok_ads(
    gsheet: GoogleSheetApi,
    session,
    types: str,
    start_date,
    end_date,
    run_id: str,
) -> str:
    return await gsheet.campaign_ads(
        types=types,
        range_name="'TikTok Ads Campaign'!A:I",
        start_date=start_date,
        end_date=end_date,
        session=session,
        classes=TikTokAds,
        run_id=run_id,
    )


async def _run_adjust_callbacks(_gsheet, session, types, start_date, end_date, run_id):
    from app.etl.adjust.sheet_sync import sync_register_sheet
    result = await process_callbacks(session, types, start_date, end_date, run_id)
    try:
        sync_result = await sync_register_sheet(session)
    except Exception:
        await session.rollback()
        raise HTTPException(502, "Adjust callbacks processed; register GSheet sync failed. Retry the Adjust ETL to resume safely.") from None
    return f"{result} {sync_result}"


async def _run_gpt_ads(_gsheet, session, types, start_date, end_date, run_id):
    return await run_gpt_ads(session, types, start_date, end_date, run_id)


async def _run_ga4_user_acquisition(gsheet, session, types, start_date, end_date, run_id):
    return await run_acquisition(gsheet.extractor, session, types, start_date, end_date, run_id)


async def _run_ois_registrations(gsheet, session, types, start_date, end_date, run_id):
    return await run_ois(gsheet.extractor, session, types, start_date, end_date, run_id)


PIPELINE_EXECUTORS: dict[str, PipelineExecutor] = create_pipeline_executors(
    _run_unique_campaign=_run_unique_campaign,
    _run_google_ads=_run_google_ads,
    _run_facebook_ads=_run_facebook_ads,
    _run_tiktok_ads=_run_tiktok_ads,
    _run_adjust_callbacks=_run_adjust_callbacks,
    _run_gpt_ads=_run_gpt_ads,
    _run_ga4_user_acquisition=_run_ga4_user_acquisition,
    _run_ois_registrations=_run_ois_registrations,
)


def resolve_run_window(data: str, types: str, start_date, end_date) -> tuple[Any, Any]:
    """Resolve the effective ETL date window for one requested source update.

    Args:
        data (str): Source key selected by the caller.
        types (str): Update mode, for example scheduled or manual/custom.
        start_date: Optional explicit start date from the request payload.
        end_date: Optional explicit end date from the request payload.

    Returns:
        tuple[Any, Any]: Normalized ``(start_date, end_date)`` pair, or
        ``(None, None)`` for sources that do not operate on date windows.
    """
    if data == "tools_fixed_cost":
        return resolve_tools_fixed_cost_window(types, start_date, end_date)
    if data == "gpt_ads":
        return resolve_gpt_ads_window(types, start_date, end_date)
    if data == "adjust_callbacks" and types == "auto":
        return None, None
    if data == "unique_campaign":
        return None, None
    if data == "apple_report_request":
        return None, None
    if data == "tiktok_insights" and types == "auto":
        snapshot_date = datetime.now().date()
        return snapshot_date, snapshot_date
    if data == "apple_install" and types == "auto":
        complete_date = datetime.now().date() - timedelta(days=5)
        return complete_date, complete_date
    return resolve_date_window(types, start_date, end_date)


async def count_source_rows(session, source: str, window_start=None, window_end=None) -> int | None:
    """Count current rows in the target table for one ETL source."""
    if source == "adjust_callbacks":
        return await count_callback_facts(session)
    model = SOURCE_MODELS.get(source)
    if model is None:
        return None
    query = select(func.count()).select_from(model)
    date_column_name = SOURCE_DATE_COLUMNS.get(source)
    if window_start is not None and window_end is not None and date_column_name is not None:
        query = query.where(getattr(model, date_column_name).between(window_start, window_end))
    if source in {"first_deposit", "app_first_deposit"}:
        app_tag = func.lower(func.trim(func.coalesce(DataDepo.tag, ""))).in_(
            ("google", "facebook", "off_facebook")
        )
        query = query.where(app_tag if source == "app_first_deposit" else ~app_tag)
    result = await session.execute(query)
    return int(result.scalar_one())


async def execute_update_job(
    *,
    run_id: str,
    data: str,
    types: str,
    start_date,
    end_date,
) -> dict[str, Any]:
    """Execute one ETL task and persist lifecycle status into ``etl_run``.

    Args:
        run_id (str): Existing ETL run identifier that tracks job status.
        data (str): Source key to process.
        types (str): Trigger mode that influences date-window resolution.
        start_date: Optional requested start date.
        end_date: Optional requested end date.

    Returns:
        dict[str, Any]: Structured result payload describing whether the job
        succeeded and the message or error captured for the run.
    """
    logger.info(
        json.dumps(
            {
                "event": "etl_background_job_started",
                "run_id": run_id,
                "source": data,
                "types": types,
            },
            default=str,
        )
    )

    started_perf = perf_counter()

    def _duration_ms() -> int:
        return int((perf_counter() - started_perf) * 1000)

    async def _mark_success(
        message: str,
        *,
        duration_ms: int,
        rows_loaded: int | None,
    ) -> None:
        quality_report = build_quality_report(
            source=data,
            status="success",
            message=message,
            rows_loaded=rows_loaded,
            duration_ms=duration_ms,
        )
        async with sqlite_async_session() as status_session:
            await complete_run(
                session=status_session,
                run_id=run_id,
                message=message,
                rows_loaded=rows_loaded,
                duration_ms=duration_ms,
                quality_report=quality_report,
            )

    async def _mark_failed(error_detail: str, *, duration_ms: int) -> None:
        quality_report = build_quality_report(
            source=data,
            status="failed",
            error_detail=error_detail,
            duration_ms=duration_ms,
        )
        async with sqlite_async_session() as status_session:
            await fail_run(
                session=status_session,
                run_id=run_id,
                error_detail=error_detail,
                duration_ms=duration_ms,
                quality_report=quality_report,
            )

    async def _mark_running() -> None:
        async with sqlite_async_session() as status_session:
            await mark_run_running(session=status_session, run_id=run_id)

    async with sqlite_async_session() as session:
        try:
            await _mark_running()
            gsheet = None if data in {"adjust_callbacks", "gpt_ads"} else GoogleSheetApi()
            executor = PIPELINE_EXECUTORS.get(data)
            if executor is None:
                raise HTTPException(status_code=404, detail="Please chose one data to update!")
            message = await executor(gsheet, session, types, start_date, end_date, run_id)

            if not message:
                raise HTTPException(status_code=404, detail="Something is error, data update is failed!")

            duration_ms = _duration_ms()
            target_start, target_end = resolve_run_window(data, types, start_date, end_date)
            rows_loaded = await count_source_rows(
                session=session,
                source=data,
                window_start=target_start,
                window_end=target_end,
            )
            await _mark_success(
                message=message,
                duration_ms=duration_ms,
                rows_loaded=rows_loaded,
            )
            if data in {
                "gpt_ads",
                "google_ads",
                "facebook_ads",
                "tiktok_ads",
                "daily_register",
                "regis_utm_daily",
                "first_deposit",
                "first_deposit_ba",
                "app_first_deposit",
                "ms_deposit",
                "play_console_install_metrics",
                "apple_install",
                "apple_install_snapshot",
                "unique_campaign",
                "instagram_insights",
                "instagram_media_insights",
                "tiktok_insights",
                "tiktok_media_insights",
                "youtube_daily_insight",
                "youtube_media_insight",
                "facebook_page_insights",
                "facebook_page_media_insights",
            }:
                clear_campaign_analytics_cache()
            logger.info(
                json.dumps(
                    {
                        "event": "etl_background_job_completed",
                        "run_id": run_id,
                        "source": data,
                        "status": "success",
                        "message": message,
                        "rows_loaded": rows_loaded,
                        "duration_ms": duration_ms,
                    },
                    default=str,
                )
            )
            return {
                "success": True,
                "run_id": run_id,
                "source": data,
                "message": message,
                "rows_loaded": rows_loaded,
                "duration_ms": duration_ms,
            }
        except HTTPException as error:
            error_detail = str(error.detail)
            duration_ms = _duration_ms()
            await _mark_failed(error_detail=error_detail, duration_ms=duration_ms)
            logger.error(
                json.dumps(
                    {
                        "event": "etl_background_job_failed_http",
                        "run_id": run_id,
                        "source": data,
                        "status": "failed",
                        "error": error_detail,
                        "duration_ms": duration_ms,
                    },
                    default=str,
                )
            )
            return {
                "success": False,
                "run_id": run_id,
                "source": data,
                "error": error_detail,
                "duration_ms": duration_ms,
            }
        except Exception as error:
            error_detail = str(error)
            duration_ms = _duration_ms()
            await _mark_failed(error_detail=error_detail, duration_ms=duration_ms)
            logger.error(
                json.dumps(
                    {
                        "event": "etl_background_job_failed",
                        "run_id": run_id,
                        "source": data,
                        "status": "failed",
                        "error": error_detail,
                        "duration_ms": duration_ms,
                    },
                    default=str,
                )
            )
            return {
                "success": False,
                "run_id": run_id,
                "source": data,
                "error": error_detail,
                "duration_ms": duration_ms,
            }


async def trigger_and_wait_update_job(
    *,
    data: str,
    types: str = "auto",
    start_date=None,
    end_date=None,
    triggered_by: str | None = None,
) -> dict[str, Any]:
    """Create an ``etl_run`` row, execute the ETL, and return the final status."""
    window_start, window_end = resolve_run_window(
        data=data,
        types=types,
        start_date=start_date,
        end_date=end_date,
    )
    async with sqlite_async_session() as session:
        await cleanup_stale_runs(session=session)
        run_id = await start_run(
            session=session,
            source=data,
            mode=types,
            window_start=window_start,
            window_end=window_end,
            triggered_by=triggered_by,
        )
    return await execute_update_job(
        run_id=run_id,
        data=data,
        types=types,
        start_date=start_date,
        end_date=end_date,
    )
