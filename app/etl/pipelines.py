"""Pipeline orchestration for external API ETL."""

from __future__ import annotations

from datetime import datetime, timedelta

from sqlalchemy import delete, func, select
from sqlalchemy.ext.asyncio import AsyncSession

from app.db.models.external_api import (
    AllDepo,
    FirstDepo,
    AllSubscription,  # noqa: F401 - preserve existing import path
    FirstSubs,  # noqa: F401 - preserve existing import path
    DataSocmed,
    AppleInstall,
    DailyRegister,
    DataDepo,
    DataDepoBa,
    DataMsDeposit,
    FacebookPageInsights,
    FacebookPageMediaInsights,
    Ga4DailyMetrics,
    InstagramInsights,
    InstagramMediaInsights,
    PlayConsoleInstallMetrics,
    RegisUtmDaily,
    TikTokInsights,
    TikTokMediaInsights,
    YouTubeDailyInsight,
    YouTubeMediaInsight,
)
from app.etl.extract import ExternalApiExtractor
from app.etl.app_first_deposit import run_app_first_deposit
from app.etl.all_subscription import run_all_subscription
from app.etl.first_subs import run_first_subs
from app.etl.deposit_aggregate_pipeline import run_all_depo, run_first_depo
from app.etl.load import (
    build_data_socmed_rows, upsert_data_socmed_rows,
    build_all_subscription_rows, upsert_all_subscription_rows,  # noqa: F401 - preserve import paths
    build_first_subs_rows, upsert_first_subs_rows,  # noqa: F401 - preserve import paths
    build_all_depo_rows, upsert_all_depo_rows,
    build_first_depo_rows, upsert_first_depo_rows,
    build_apple_install_rows,
    build_ads_rows,
    build_daily_register_rows,
    build_facebook_page_insights_rows,
    build_facebook_page_media_insights_rows,
    build_first_deposit_rows,
    build_ms_deposit_rows,
    build_play_console_install_rows,
    build_regis_utm_daily_rows,
    build_ga4_rows,
    build_instagram_insights_rows,
    build_instagram_media_insights_rows,
    build_tiktok_insights_rows,
    build_tiktok_media_insights_rows,
    build_youtube_daily_insight_rows,
    build_youtube_media_insight_rows,
    delete_first_deposit_ba_rows_in_window,
    delete_first_deposit_rows_in_window,
    delete_apple_install_rows_in_window,
    delete_ms_deposit_rows_in_window,
    delete_play_console_install_rows_in_window,
    delete_rows_in_date_window,
    upsert_ads_rows,
    upsert_apple_install_rows,
    upsert_daily_register_rows,
    upsert_facebook_page_insights_rows,
    upsert_facebook_page_media_insights_rows,
    upsert_first_deposit_ba_rows,
    upsert_first_deposit_rows,
    upsert_ms_deposit_rows,
    upsert_play_console_install_rows,
    upsert_regis_utm_daily_rows,
    upsert_ga4_rows,
    upsert_instagram_insights_rows,
    upsert_instagram_media_insights_rows,
    upsert_tiktok_insights_rows,
    upsert_tiktok_media_insights_rows,
    upsert_youtube_daily_insight_rows,
    upsert_youtube_media_insight_rows,
)
from app.etl.quality import (
    validate_data_socmed_dataframe,
    validate_all_subscription_dataframe,  # noqa: F401 - preserve existing import path
    validate_first_subs_dataframe,  # noqa: F401 - preserve existing import path
    validate_all_depo_dataframe,
    validate_first_depo_dataframe,
    validate_apple_install_dataframe,
    validate_ads_dataframe,
    validate_daily_register_dataframe,
    validate_facebook_page_insights_dataframe,
    validate_facebook_page_media_insights_dataframe,
    validate_first_deposit_dataframe,
    validate_ms_deposit_dataframe,
    validate_play_console_install_dataframe,
    validate_regis_utm_daily_dataframe,
    validate_ga4_dataframe,
    validate_instagram_insights_dataframe,
    validate_instagram_media_insights_dataframe,
    validate_tiktok_insights_dataframe,
    validate_tiktok_media_insights_dataframe,
    validate_youtube_daily_insight_dataframe,
    validate_youtube_media_insight_dataframe,
)
from app.etl.install_pipeline import InstallPipelineMixin
from app.etl.registration_pipeline import RegistrationPipelineMixin
from app.etl.deposit_source_pipeline import DepositSourcePipelineMixin
from app.etl.youtube_pipeline import YouTubePipelineMixin
from app.etl.tiktok_pipeline import TikTokPipelineMixin
from app.etl.facebook_page_pipeline import FacebookPagePipelineMixin
from app.etl.instagram_pipeline import InstagramPipelineMixin
from app.etl.campaign_ads_pipeline import CampaignAdsPipelineMixin
from app.etl.ga4.daily_pipeline import Ga4DailyPipelineMixin
from app.etl.pipeline_core import DateWindowPipelineRunner, DateWindowPipelineSpec
from app.etl.staging import (
    stage_apple_install_raw,
    stage_ads_raw,
    stage_facebook_page_insights_raw,
    stage_facebook_page_media_insights_raw,
    stage_first_deposit_raw,
    stage_ga4_raw,
    stage_instagram_insights_raw,
    stage_instagram_media_insights_raw,
    stage_tiktok_insights_raw,
    stage_tiktok_media_insights_raw,
    stage_youtube_daily_insight_raw,
    stage_youtube_media_insight_raw,
    stage_ms_deposit_raw,
    stage_play_console_install_raw,
)
from app.etl.transform import (
    parse_data_socmed_dataframe,
    parse_all_subscription_dataframe,  # noqa: F401 - preserve existing import path
    parse_first_subs_dataframe,  # noqa: F401 - preserve existing import path
    parse_all_depo_dataframe,
    parse_first_depo_dataframe,
    parse_apple_install_dataframe,
    parse_ads_dataframe,
    parse_daily_register_dataframe,
    parse_facebook_page_insights_dataframe,
    parse_facebook_page_media_insights_dataframe,
    parse_first_deposit_dataframe,
    parse_app_first_deposit_dataframe,  # noqa: F401 - preserve existing import path
    parse_first_deposit_ba_dataframe,
    parse_ms_deposit_dataframe,
    parse_play_console_install_dataframe,
    parse_regis_utm_daily_dataframe,
    parse_ga4_dataframe,
    parse_instagram_insights_dataframe,
    parse_instagram_media_insights_dataframe,
    parse_tiktok_insights_dataframe,
    parse_tiktok_media_insights_dataframe,
    parse_youtube_daily_insight_dataframe,
    parse_youtube_media_insight_dataframe,
)


class GoogleSheetApi(InstallPipelineMixin, RegistrationPipelineMixin,
                     DepositSourcePipelineMixin, YouTubePipelineMixin, TikTokPipelineMixin,
                     FacebookPagePipelineMixin, InstagramPipelineMixin, CampaignAdsPipelineMixin,
                     Ga4DailyPipelineMixin, DateWindowPipelineRunner):
    """Orchestrate ETL pipelines for external spreadsheet/API sources.

    This service coordinates end-to-end ETL flow per source:
        - resolve date window,
        - extract raw payload,
        - stage raw payload for auditability,
        - transform and validate data quality,
        - upsert into final tables,
        - emit structured log events and ETL status messages.
    """

    def __init__(self):
        super().__init__()
        self.extractor = ExternalApiExtractor()
        self.service = self.extractor.service
        self.sheet_id = self.extractor.sheet_id

    async def _fetch_sheet_values(self, range_name: str) -> list:
        """Fetch raw tabular rows from a Google Sheets range.

        Args:
            range_name (str): Source range in A1 notation.

        Returns:
            list: Raw values payload returned by the Sheets extractor.
        """
        return await self.extractor.fetch_sheet_values(range_name)

    async def _fetch_google_ads_metrics(self, start_date, end_date) -> list[dict]:
        """Fetch raw Google Ads API metrics for the requested ETL window."""
        return await self.extractor.fetch_google_ads_metrics(start_date=start_date, end_date=end_date)

    async def _fetch_facebook_ads_metrics(self, start_date, end_date) -> list[dict]:
        """Fetch raw Meta Ads API metrics for the requested ETL window."""
        return await self.extractor.fetch_facebook_ads_metrics(start_date=start_date, end_date=end_date)

    async def _fetch_ga4_daily_metrics(self, start_date, end_date) -> list[dict]:
        """Fetch raw GA4 daily metrics for the requested ETL window.

        Args:
            start_date: Inclusive start date for the GA4 query.
            end_date: Inclusive end date for the GA4 query.

        Returns:
            list[dict]: Raw GA4 report rows normalized by the extractor.
        """
        return await self.extractor.fetch_ga4_daily_metrics(start_date=start_date, end_date=end_date)

    async def _fetch_instagram_insights(
        self,
        start_date,
        end_date,
        cached_follow_activity: dict | None = None,
        cached_media_totals: dict | None = None,
    ) -> list[dict]:
        """Fetch raw Instagram daily insight metrics for the requested ETL window."""
        return await self.extractor.fetch_instagram_insights(
            start_date=start_date,
            end_date=end_date,
            cached_follow_activity=cached_follow_activity,
            cached_media_totals=cached_media_totals,
        )

    async def _fetch_play_console_install_metrics(self, start_date, end_date) -> list[dict]:
        """Fetch raw Google Play Console install metrics for the requested window."""
        return await self.extractor.fetch_play_console_install_rows(start_date=start_date, end_date=end_date)

    async def _fetch_apple_install(self, start_date, end_date) -> list[dict]:
        """Fetch App Store Connect download, install, deletion, and session reports."""
        return await self.extractor.fetch_apple_install_rows(
            start_date=start_date,
            end_date=end_date,
            access_type="ONGOING",
        )

    async def _fetch_apple_install_snapshot(self, start_date, end_date) -> list[dict]:
        """Fetch one-time historical App Store Connect analytics reports."""
        return await self.extractor.fetch_apple_install_rows(
            start_date=start_date,
            end_date=end_date,
            access_type="ONE_TIME_SNAPSHOT",
        )

    async def _fetch_instagram_media_insights(self, start_date, end_date) -> list[dict]:
        """Fetch raw Instagram post/reels media insight metrics for the requested ETL window."""
        return await self.extractor.fetch_instagram_media_insights(start_date=start_date, end_date=end_date)

    async def _fetch_tiktok_insights(self, start_date, end_date) -> list[dict]:
        """Fetch raw TikTok account-level snapshot metrics for the requested ETL window."""
        return await self.extractor.fetch_tiktok_insights(start_date=start_date, end_date=end_date)

    async def _fetch_tiktok_media_insights(self, start_date, end_date) -> list[dict]:
        """Fetch raw TikTok video metrics for the requested ETL window."""
        return await self.extractor.fetch_tiktok_media_insights(start_date=start_date, end_date=end_date)

    async def _fetch_youtube_daily_insight(self, start_date, end_date) -> list[dict]:
        """Fetch raw YouTube channel metrics for the requested ETL window."""
        return await self.extractor.fetch_youtube_daily_insight(
            start_date=start_date,
            end_date=end_date,
        )

    async def _fetch_youtube_media_insight(self, start_date, end_date) -> list[dict]:
        """Fetch YouTube per-content snapshots for the requested publish window."""
        return await self.extractor.fetch_youtube_media_insight(
            start_date=start_date,
            end_date=end_date,
        )

    async def _fetch_facebook_page_insights(self, start_date, end_date) -> list[dict]:
        """Fetch raw Facebook Page daily insight metrics for the requested ETL window."""
        return await self.extractor.fetch_facebook_page_insights(start_date=start_date, end_date=end_date)

    async def _fetch_facebook_page_media_insights(self, start_date, end_date) -> list[dict]:
        """Fetch raw Facebook Page post/media insight metrics for the requested ETL window."""
        return await self.extractor.fetch_facebook_page_media_insights(start_date=start_date, end_date=end_date)

    async def _fetch_first_deposit_records(self) -> list[dict]:
        """Fetch raw first-deposit rows from the configured external endpoint.

        Returns:
            list[dict]: JSON records returned by the first-deposit extractor.
        """
        return await self.extractor.fetch_first_deposit_records()

    async def _fetch_ms_deposit_records(self) -> list[dict]:
        """Fetch raw MS1 deposit/activity rows from the configured sheet."""
        return await self.extractor.fetch_ms_deposit_records()

    async def _fetch_daily_register_rows(self) -> list:
        """Fetch raw daily registration rows from the configured Google Sheet."""
        return await self.extractor.fetch_daily_register_rows()

    async def _fetch_regis_utm_daily_rows(self) -> list:
        """Fetch raw All Regis daily source totals from the configured Google Sheet."""
        return await self.extractor.fetch_regis_utm_daily_rows()

    @staticmethod
    def _parse_ads_dataframe(raw_rows: list):
        """Parse raw ads payload rows into a normalized dataframe.

        Args:
            raw_rows (list): Raw rows extracted from Google Sheets.

        Returns:
            pd.DataFrame: Standardized dataframe used by downstream DQ/load steps.
        """
        return parse_ads_dataframe(raw_rows)

    @staticmethod
    def _parse_ga4_dataframe(raw_rows: list[dict]):
        """Parse raw GA4 API rows into a normalized dataframe.

        Args:
            raw_rows (list[dict]): Extractor-normalized GA4 report rows.

        Returns:
            pd.DataFrame: Daily ``date + source`` dataframe for validation/load.
        """
        return parse_ga4_dataframe(raw_rows)

    @staticmethod
    def _parse_first_deposit_dataframe(raw_rows: list[dict]):
        """Parse raw first-deposit API rows into a normalized dataframe.

        Args:
            raw_rows (list[dict]): Raw JSON records fetched from the deposit API.

        Returns:
            pd.DataFrame: Normalized dataframe suitable for first-deposit DQ and
            upsert into ``data_depo``.
        """
        return parse_first_deposit_dataframe(raw_rows)

    @staticmethod
    def _parse_first_deposit_ba_dataframe(raw_rows: list[dict]):
        """Parse raw BA first-deposit rows into a normalized dataframe."""
        return parse_first_deposit_ba_dataframe(raw_rows)

    @staticmethod
    def _parse_ms_deposit_dataframe(raw_rows: list[dict]):
        """Parse raw MS1 deposit/activity rows into a normalized dataframe."""
        return parse_ms_deposit_dataframe(raw_rows)

    @staticmethod
    def _parse_daily_register_dataframe(raw_rows: list):
        """Parse raw daily register rows into a normalized dataframe."""
        return parse_daily_register_dataframe(raw_rows)

    @staticmethod
    def _parse_regis_utm_daily_dataframe(raw_rows: list):
        """Parse All Regis rows into normalized date/source/value totals."""
        return parse_regis_utm_daily_dataframe(raw_rows)

    @staticmethod
    def _parse_play_console_install_dataframe(raw_rows: list[dict]):
        """Parse raw Play Console install report rows into normalized metrics."""
        return parse_play_console_install_dataframe(raw_rows)

    @staticmethod
    def _parse_apple_install_dataframe(raw_rows: list[dict]):
        return parse_apple_install_dataframe(raw_rows)

    @staticmethod
    def _parse_instagram_insights_dataframe(raw_rows: list[dict]):
        """Parse raw Instagram insights into a normalized dataframe."""
        return parse_instagram_insights_dataframe(raw_rows)

    @staticmethod
    def _parse_instagram_media_insights_dataframe(raw_rows: list[dict]):
        """Parse raw Instagram media insights into a normalized dataframe."""
        return parse_instagram_media_insights_dataframe(raw_rows)

    @staticmethod
    def _parse_tiktok_insights_dataframe(raw_rows: list[dict]):
        """Parse raw TikTok insights into a normalized dataframe."""
        return parse_tiktok_insights_dataframe(raw_rows)

    @staticmethod
    def _parse_tiktok_media_insights_dataframe(raw_rows: list[dict]):
        """Parse raw TikTok media insights into a normalized dataframe."""
        return parse_tiktok_media_insights_dataframe(raw_rows)

    @staticmethod
    def _parse_youtube_daily_insight_dataframe(raw_rows: list[dict]):
        """Parse raw YouTube channel metrics into a normalized dataframe."""
        return parse_youtube_daily_insight_dataframe(raw_rows)

    @staticmethod
    def _parse_youtube_media_insight_dataframe(raw_rows: list[dict]):
        """Parse raw YouTube media snapshots into a normalized dataframe."""
        return parse_youtube_media_insight_dataframe(raw_rows)

    @staticmethod
    def _parse_facebook_page_insights_dataframe(raw_rows: list[dict]):
        """Parse raw Facebook Page insights into a normalized dataframe."""
        return parse_facebook_page_insights_dataframe(raw_rows)

    @staticmethod
    def _parse_facebook_page_media_insights_dataframe(raw_rows: list[dict]):
        """Parse raw Facebook Page media insights into a normalized dataframe."""
        return parse_facebook_page_media_insights_dataframe(raw_rows)

    @staticmethod
    def _build_ads_models(df, model_cls, pull_date):
        """Convert normalized ads dataframe into insert payload rows.

        Args:
            df: Validated ads dataframe.
            model_cls: Unused placeholder to keep helper signature aligned with
                other ETL builder helpers.
            pull_date: ETL pull date recorded on loaded rows.

        Returns:
            list[dict]: Ads load payload rows.
        """
        del model_cls
        return build_ads_rows(df=df, pull_date=pull_date)

    @staticmethod
    def _build_ga4_models(df, pull_date):
        """Convert validated GA4 dataframe into load payload rows.

        Args:
            df: Validated GA4 dataframe.
            pull_date: ETL pull date recorded on loaded rows.

        Returns:
            list[dict]: ``ga4_daily_metrics`` payload rows.
        """
        return build_ga4_rows(df=df, pull_date=pull_date)

    @staticmethod
    def _build_first_deposit_models(df, pull_date):
        """Convert validated first-deposit dataframe into load payload rows.

        Args:
            df: Validated first-deposit dataframe.
            pull_date: ETL pull date recorded on loaded rows.

        Returns:
            list[dict]: ``data_depo`` payload rows for idempotent upsert.
        """
        return build_first_deposit_rows(df=df, pull_date=pull_date)

    @staticmethod
    def _build_first_deposit_ba_models(df, pull_date):
        """Convert validated BA first-deposit rows into load payloads."""
        return build_first_deposit_rows(df=df, pull_date=pull_date)

    @staticmethod
    def _build_ms_deposit_models(df, pull_date):
        """Convert validated MS1 deposit/activity rows into load payloads."""
        return build_ms_deposit_rows(df=df, pull_date=pull_date)

    @staticmethod
    def _build_daily_register_models(df, pull_date):
        """Convert validated daily register dataframe into load payload rows."""
        return build_daily_register_rows(df=df, pull_date=pull_date)

    @staticmethod
    def _build_regis_utm_daily_models(df, pull_date):
        """Convert validated All Regis dataframe into load payload rows."""
        return build_regis_utm_daily_rows(df=df, pull_date=pull_date)

    @staticmethod
    def _build_play_console_install_models(df, pull_date):
        """Convert validated Play Console install dataframe into load payload rows."""
        return build_play_console_install_rows(df=df, pull_date=pull_date)

    @staticmethod
    def _build_apple_install_models(df, pull_date):
        return build_apple_install_rows(df=df, pull_date=pull_date)

    @staticmethod
    def _build_instagram_insights_models(df, pull_date):
        """Convert validated Instagram insights dataframe into load payload rows."""
        return build_instagram_insights_rows(df=df, pull_date=pull_date)

    @staticmethod
    def _build_instagram_media_insights_models(df, pull_date):
        """Convert validated Instagram media insights dataframe into load payload rows."""
        return build_instagram_media_insights_rows(df=df, pull_date=pull_date)

    @staticmethod
    def _build_tiktok_insights_models(df, pull_date):
        """Convert validated TikTok insights dataframe into load payload rows."""
        return build_tiktok_insights_rows(df=df, pull_date=pull_date)

    @staticmethod
    def _build_tiktok_media_insights_models(df, pull_date):
        """Convert validated TikTok media insights dataframe into load payload rows."""
        return build_tiktok_media_insights_rows(df=df, pull_date=pull_date)

    @staticmethod
    def _build_youtube_daily_insight_models(df, pull_date):
        """Convert validated YouTube daily metrics into load payload rows."""
        return build_youtube_daily_insight_rows(df=df, pull_date=pull_date)

    @staticmethod
    def _build_youtube_media_insight_models(df, pull_date):
        """Convert validated YouTube media snapshots into load payload rows."""
        return build_youtube_media_insight_rows(df=df, pull_date=pull_date)

    @staticmethod
    def _build_facebook_page_insights_models(df, pull_date):
        """Convert validated Facebook Page insights dataframe into load payload rows."""
        return build_facebook_page_insights_rows(df=df, pull_date=pull_date)

    @staticmethod
    def _build_facebook_page_media_insights_models(df, pull_date):
        """Convert validated Facebook Page media insights dataframe into load payload rows."""
        return build_facebook_page_media_insights_rows(df=df, pull_date=pull_date)














    async def app_first_deposit(
        self, session: AsyncSession, start_date=None, end_date=None,
        types: str = "auto", run_id: str | None = None,
    ) -> str:
        """Load App Install paid-source deposits into the shared data_depo table."""
        return await run_app_first_deposit(
            self, session=session, start_date=start_date, end_date=end_date,
            types=types, run_id=run_id,
        )









    async def all_depo(self, session: AsyncSession, start_date=None, end_date=None,
                       types: str = "auto", run_id: str | None = None) -> str:
        """Replace the selected daily aggregate window from ALL DEPO."""
        return await run_all_depo(self, session, start_date, end_date, types, run_id)


    async def first_depo(self, session: AsyncSession, start_date=None, end_date=None,
                       types: str = "auto", run_id: str | None = None) -> str:
        """Replace the selected daily aggregate window from FIRST DEPO."""
        return await run_first_depo(self, session, start_date, end_date, types, run_id)


    async def all_subscription(self, session: AsyncSession, start_date=None, end_date=None,
                       types: str = "auto", run_id: str | None = None) -> str:
        """Replace the selected daily aggregate window from ALL RAW SUBS."""
        return await run_all_subscription(
            self, session=session, start_date=start_date, end_date=end_date,
            types=types, run_id=run_id,
        )


    async def first_subs(self, session: AsyncSession, start_date=None, end_date=None,
                       types: str = "auto", run_id: str | None = None) -> str:
        """Replace the selected daily aggregate window from FIRST SUBS."""
        return await run_first_subs(
            self, session=session, start_date=start_date, end_date=end_date,
            types=types, run_id=run_id,
        )


    async def data_socmed(self, session: AsyncSession, start_date=None, end_date=None,
                          types: str = "auto", run_id: str | None = None) -> str:
        """Replace registrations in the requested registration-date window."""
        async def extract(_start, _end):
            return await self.extractor.fetch_data_socmed_rows()

        async def stage(session_, raw_rows, run_id_):
            return await stage_ads_raw(
                session_, raw_rows, run_id=run_id_, source="data_socmed",
                range_name=self.extractor.data_socmed_sheet_range,
            )

        async def delete_window(session_, target_start, target_end):
            result = await session_.execute(delete(DataSocmed).where(
                DataSocmed.tgl_regis.between(target_start, target_end)
            ))
            return int(result.rowcount or 0)

        return await self._run_date_window_pipeline(
            spec=DateWindowPipelineSpec(
                label="data_socmed", source="data_socmed", empty_metric_name="Data Socmed",
                date_column="tgl_regis", auto_skip_model=DataSocmed,
                extract=extract, stage=stage, parse=parse_data_socmed_dataframe,
                validate=validate_data_socmed_dataframe, build_rows=build_data_socmed_rows,
                delete_window=delete_window, load_rows=upsert_data_socmed_rows,
            ),
            session=session, start_date=start_date, end_date=end_date, types=types, run_id=run_id,
        )


AnalyticsEtlPipelines = GoogleSheetApi
