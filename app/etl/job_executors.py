"""Adapters from ETL source names to pipeline methods."""

from __future__ import annotations

from app.etl.pipelines import GoogleSheetApi


async def _run_ga4_daily_metrics(
    gsheet: GoogleSheetApi,
    session,
    types: str,
    start_date,
    end_date,
    run_id: str,
) -> str:
    return await gsheet.ga4_daily_metrics(
        types=types,
        start_date=start_date,
        end_date=end_date,
        session=session,
        run_id=run_id,
    )


async def _run_daily_register(
    gsheet: GoogleSheetApi,
    session,
    types: str,
    start_date,
    end_date,
    run_id: str,
) -> str:
    return await gsheet.daily_register(
        types=types,
        start_date=start_date,
        end_date=end_date,
        session=session,
        run_id=run_id,
    )


async def _run_regis_utm_daily(
    gsheet: GoogleSheetApi, session, types: str, start_date, end_date, run_id: str,
) -> str:
    """Run All Regis daily source ETL."""
    return await gsheet.regis_utm_daily(
        types=types, start_date=start_date, end_date=end_date, session=session, run_id=run_id,
    )


async def _run_instagram_insights(
    gsheet: GoogleSheetApi,
    session,
    types: str,
    start_date,
    end_date,
    run_id: str,
) -> str:
    return await gsheet.instagram_insights(
        types=types,
        start_date=start_date,
        end_date=end_date,
        session=session,
        run_id=run_id,
    )


async def _run_instagram_media_insights(
    gsheet: GoogleSheetApi,
    session,
    types: str,
    start_date,
    end_date,
    run_id: str,
) -> str:
    return await gsheet.instagram_media_insights(
        types=types,
        start_date=start_date,
        end_date=end_date,
        session=session,
        run_id=run_id,
    )


async def _run_tiktok_insights(
    gsheet: GoogleSheetApi,
    session,
    types: str,
    start_date,
    end_date,
    run_id: str,
) -> str:
    return await gsheet.tiktok_insights(
        types=types,
        start_date=start_date,
        end_date=end_date,
        session=session,
        run_id=run_id,
    )


async def _run_tiktok_media_insights(
    gsheet: GoogleSheetApi,
    session,
    types: str,
    start_date,
    end_date,
    run_id: str,
) -> str:
    return await gsheet.tiktok_media_insights(
        types=types,
        start_date=start_date,
        end_date=end_date,
        session=session,
        run_id=run_id,
    )


async def _run_youtube_daily_insight(
    gsheet: GoogleSheetApi,
    session,
    types: str,
    start_date,
    end_date,
    run_id: str,
) -> str:
    return await gsheet.youtube_daily_insight(
        types=types,
        start_date=start_date,
        end_date=end_date,
        session=session,
        run_id=run_id,
    )


async def _run_youtube_media_insight(
    gsheet: GoogleSheetApi,
    session,
    types: str,
    start_date,
    end_date,
    run_id: str,
) -> str:
    return await gsheet.youtube_media_insight(
        types=types,
        start_date=start_date,
        end_date=end_date,
        session=session,
        run_id=run_id,
    )


async def _run_facebook_page_insights(
    gsheet: GoogleSheetApi,
    session,
    types: str,
    start_date,
    end_date,
    run_id: str,
) -> str:
    return await gsheet.facebook_page_insights(
        types=types,
        start_date=start_date,
        end_date=end_date,
        session=session,
        run_id=run_id,
    )


async def _run_facebook_page_media_insights(
    gsheet: GoogleSheetApi,
    session,
    types: str,
    start_date,
    end_date,
    run_id: str,
) -> str:
    return await gsheet.facebook_page_media_insights(
        types=types,
        start_date=start_date,
        end_date=end_date,
        session=session,
        run_id=run_id,
    )


async def _run_first_deposit(
    gsheet: GoogleSheetApi,
    session,
    types: str,
    start_date,
    end_date,
    run_id: str,
) -> str:
    return await gsheet.first_deposit(
        types=types,
        start_date=start_date,
        end_date=end_date,
        session=session,
        run_id=run_id,
    )


async def _run_ms_deposit(
    gsheet: GoogleSheetApi,
    session,
    types: str,
    start_date,
    end_date,
    run_id: str,
) -> str:
    return await gsheet.ms_deposit(
        types=types,
        start_date=start_date,
        end_date=end_date,
        session=session,
        run_id=run_id,
    )


async def _run_app_first_deposit(gsheet, session, types, start_date, end_date, run_id) -> str:
    return await gsheet.app_first_deposit(
        session=session, types=types, start_date=start_date,
        end_date=end_date, run_id=run_id,
    )


async def _run_first_deposit_ba(
    gsheet: GoogleSheetApi,
    session,
    types: str,
    start_date,
    end_date,
    run_id: str,
) -> str:
    return await gsheet.first_deposit_ba(
        types=types,
        start_date=start_date,
        end_date=end_date,
        session=session,
        run_id=run_id,
    )


async def _run_play_console_install_metrics(
    gsheet: GoogleSheetApi,
    session,
    types: str,
    start_date,
    end_date,
    run_id: str,
) -> str:
    return await gsheet.play_console_install_metrics(
        types=types,
        start_date=start_date,
        end_date=end_date,
        session=session,
        run_id=run_id,
    )


async def _run_apple_install(
    gsheet: GoogleSheetApi,
    session,
    types: str,
    start_date,
    end_date,
    run_id: str,
) -> str:
    return await gsheet.apple_install(
        types=types,
        start_date=start_date,
        end_date=end_date,
        session=session,
        run_id=run_id,
    )


async def _run_apple_install_snapshot(
    gsheet: GoogleSheetApi,
    session,
    types: str,
    start_date,
    end_date,
    run_id: str,
) -> str:
    return await gsheet.apple_install_snapshot(
        types=types,
        start_date=start_date,
        end_date=end_date,
        session=session,
        run_id=run_id,
    )


async def _run_apple_report_request(
    gsheet: GoogleSheetApi,
    session,
    types: str,
    start_date,
    end_date,
    run_id: str,
) -> str:
    return await gsheet.apple_report_request(
        types=types,
        start_date=start_date,
        end_date=end_date,
        session=session,
        run_id=run_id,
    )


async def _run_all_depo(gsheet, session, types, start_date, end_date, run_id) -> str:
    return await gsheet.all_depo(
        session=session, types=types, start_date=start_date, end_date=end_date, run_id=run_id,
    )


async def _run_first_depo(gsheet, session, types, start_date, end_date, run_id) -> str:
    return await gsheet.first_depo(
        session=session, types=types, start_date=start_date, end_date=end_date, run_id=run_id,
    )


async def _run_all_subscription(gsheet, session, types, start_date, end_date, run_id) -> str:
    return await gsheet.all_subscription(
        session=session, types=types, start_date=start_date, end_date=end_date, run_id=run_id,
    )


async def _run_first_subs(gsheet, session, types, start_date, end_date, run_id) -> str:
    return await gsheet.first_subs(
        session=session, types=types, start_date=start_date, end_date=end_date, run_id=run_id,
    )


async def _run_data_socmed(gsheet, session, types, start_date, end_date, run_id) -> str:
    return await gsheet.data_socmed(
        session=session, types=types, start_date=start_date, end_date=end_date, run_id=run_id,
    )
