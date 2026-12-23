"""Extraction utilities for active external API pipelines."""

from __future__ import annotations

import asyncio
import csv  # noqa: F401 - preserve existing import path
import gzip  # noqa: F401 - preserve existing import path
import io  # noqa: F401 - preserve existing import path
import json
import time  # noqa: F401 - preserve existing import path
from datetime import date, datetime, timedelta, timezone  # noqa: F401 - preserve existing import paths
from zoneinfo import ZoneInfo  # noqa: F401 - preserve existing import path

from decouple import config
from google.ads.googleads.client import GoogleAdsClient
from google.oauth2.service_account import Credentials as ServiceAccountCredentials
from googleapiclient.discovery import build
from googleapiclient.http import MediaIoBaseDownload  # noqa: F401 - preserve import path
import httpx
from jose import jwt  # noqa: F401 - preserve existing import path

from app.core.security import decrypt_secret, encrypt_secret
from app.db.models.external_api import ManagedSecret
from app.db.session import sqlite_async_session
from app.etl.sheets_extract import SheetsExtractorMixin
from app.etl.ga4_daily_extract import Ga4DailyExtractorMixin
from app.etl.ads_extract import AdsExtractorMixin
from app.etl.youtube_extract import YouTubeExtractorMixin
from app.etl.tiktok_extract import TikTokExtractorMixin
from app.etl.meta_insights_extract import MetaInsightsExtractorMixin
from app.etl.apple_extract import (
    AppleExtractorMixin,
    APPLE_API_HISTORY_START_DATE,  # noqa: F401 - preserve import path
    _apple_report_request_secret_key,  # noqa: F401 - preserve import path
)
from app.etl.play_console_extract import (
    PlayConsoleExtractorMixin,
    _parse_gcs_bucket_config,
    _decode_play_console_csv_payload,  # noqa: F401 - preserve import path
    _play_console_month_tokens,  # noqa: F401 - preserve import path
)
from app.etl.extract_helpers import (
    extract_meta_leads,
    load_service_account_info,
    normalize_customer_id,
    normalize_meta_ad_account_id,
)


class ExternalApiExtractor(
    AppleExtractorMixin, PlayConsoleExtractorMixin, MetaInsightsExtractorMixin,
    YouTubeExtractorMixin, TikTokExtractorMixin, SheetsExtractorMixin,
    Ga4DailyExtractorMixin, AdsExtractorMixin,
):
    """Extract raw payloads from active ETL sources.

    This extractor centralizes source-specific API clients used by the ETL
    pipelines, including:
        - Google Sheets values API for ads source,
        - GA4 Analytics Data API for app/web user metrics.
    """

    def __init__(self) -> None:
        self.service = None
        self.sheet_id = config("GSHEET_SHEET_ID", default="", cast=str).strip() or None
        raw_gsheet_creds = config("GSHEET_SA_CREDS", default="", cast=str).strip()
        if raw_gsheet_creds:
            gsheet_sa_creds = load_service_account_info("GSHEET_SA_CREDS")
            creds = ServiceAccountCredentials.from_service_account_info(
                gsheet_sa_creds,
                scopes=["https://www.googleapis.com/auth/spreadsheets.readonly"],
            )
            self.service = build("sheets", version="v4", credentials=creds, cache_discovery=False)
        self.first_deposit_sheet_id = config(
            "FIRST_DEPOSIT_SHEET_ID",
            default="1avonZ9znYOExrqPUMpQJsRC8LA2MjbVPFTfmCoapA4g",
            cast=str,
        ).strip()
        self.first_deposit_sheet_range = config(
            "FIRST_DEPOSIT_SHEET_RANGE",
            default="'RAW Regis'!A:T",
            cast=str,
        ).strip()
        self.app_first_deposit_sheet_range = config(
            "APP_FIRST_DEPOSIT_GSHEET_RANGE",
            default="'App Install'!A:W",
            cast=str,
        ).strip()
        self.ms_deposit_sheet_range = config(
            "MS_DEPOSIT_SHEET_RANGE",
            default="'RAW Regis'!A:W",
            cast=str,
        ).strip()
        self.daily_regis_sheet_id = config(
            "DAILY_REGIS_SHEET_ID",
            default="1avonZ9znYOExrqPUMpQJsRC8LA2MjbVPFTfmCoapA4g",
            cast=str,
        ).strip()
        self.daily_regis_sheet_range = config(
            "DAILY_REGIS_SHEET_RANGE",
            default="'RAW Regis'!A:G",
            cast=str,
        ).strip()
        self.regis_utm_gsheet_sheet_id = config(
            "REGIS_UTM_GHSEET_SHEET_ID",
            default="",
            cast=str,
        ).strip()
        self.regis_utm_sheet_range = config(
            "REGIS_UTM_SHEET_RANGE",
            default="'All Regis'!A:C",
            cast=str,
        ).strip()
        self.ois_sheet_id = config("OIS_GSHEET_ID", default="", cast=str).strip()
        self.ois_sheet_range = config("OIS_GSHEET_RANGE", default="", cast=str).strip()
        self.data_socmed_sheet_id = config("DATA_SOCMED_GSHEET", default="", cast=str).strip()
        self.data_socmed_sheet_range = config("DATA_SOCMED_GSHEET_RANGE", default="", cast=str).strip()
        self.first_subs_sheet_range = config("FIRST_SUBS_GSHEET_RANGE", default="", cast=str).strip()
        self.all_subscription_sheet_range = config("ALL_SUBS_GSHEET_RANGE", default="", cast=str).strip()
        self.overview_sheet_id = config("OVERVIEW_GSHEET_ID", default="", cast=str).strip()
        self.summary_cost_sheet_range = config(
            "SUMMARY_COST_GHSHEET_RANGE", default="'Summary - Cost'!A:P", cast=str,
        ).strip()
        self.first_depo_sheet_range = config("FIRST_DEPO_GSHEET_RANGE", default="", cast=str).strip()
        self.all_depo_sheet_range = config("ALL_DEPO_GSHEET_RANGE", default="", cast=str).strip()
        self.ga4_property_id = config("GA4_PROPERTY_ID", default=None, cast=str)
        raw_ga4_sa_creds = config("GA4_SA_CREDS", default="", cast=str).strip()
        self.ga4_service = None
        if self.ga4_property_id and raw_ga4_sa_creds:
            ga4_sa_creds = load_service_account_info("GA4_SA_CREDS")
            ga4_creds = ServiceAccountCredentials.from_service_account_info(
                ga4_sa_creds,
                scopes=["https://www.googleapis.com/auth/analytics.readonly"],
            )
            self.ga4_service = build(
                "analyticsdata",
                version="v1beta",
                credentials=ga4_creds,
                cache_discovery=False,
            )
        self.play_console_package_name = config("PLAY_CONSOLE_NAME_APP", default="", cast=str).strip()
        play_console_bucket, play_console_prefix = _parse_gcs_bucket_config(
            config("PLAY_CONSOLE_REPORT_BUCKET", default="", cast=str)
        )
        self.play_console_report_bucket = play_console_bucket
        self.play_console_report_prefixes = [
            item.strip().strip("/")
            for item in config(
                "PLAY_CONSOLE_REPORT_PREFIXES",
                default="stats/installs,stats/store_performance,stats/acquisition",
                cast=str,
            ).split(",")
            if item.strip()
        ]
        if play_console_prefix and play_console_prefix not in self.play_console_report_prefixes:
            self.play_console_report_prefixes.insert(0, play_console_prefix)
        self.play_console_storage_service = None
        raw_play_console_sa = config("PLAY_CONSOLE_SA", default="", cast=str).strip()
        if raw_play_console_sa:
            play_console_sa = load_service_account_info("PLAY_CONSOLE_SA")
            play_console_creds = ServiceAccountCredentials.from_service_account_info(
                play_console_sa,
                scopes=["https://www.googleapis.com/auth/devstorage.read_only"],
            )
            self.play_console_storage_service = build(
                "storage",
                version="v1",
                credentials=play_console_creds,
                cache_discovery=False,
            )
        self.apple_asc_key_id = config("APPLE_ASC_KEY_ID", default="", cast=str).strip()
        self.apple_asc_issuer_id = config("APPLE_ASC_ISSUER_ID", default="", cast=str).strip()
        self.apple_asc_private_key = (
            config("APPLE_ASC_PRIVATE_KEY", default="", cast=str).strip().replace("\\n", "\n")
        )
        self.apple_asc_app_id = config("APPLE_ASC_APP_ID", default="", cast=str).strip()
        self.apple_asc_report_request_id = config(
            "APPLE_ASC_REPORT_REQUEST_ID",
            default="",
            cast=str,
        ).strip()
        self.google_ads_customer_id = normalize_customer_id(
            config("GOOGLE_ADS_CUSTOMER_ID", default="", cast=str)
        )
        self.google_ads_login_customer_id = normalize_customer_id(
            config("GOOGLE_ADS_LOGIN_CUSTOMER_ID", default="", cast=str)
        )
        self.meta_app_id = config("META_APP_ID", default="", cast=str).strip() or None
        self.meta_app_secret = config("META_APP_SECRET", default="", cast=str).strip() or None
        self.meta_api_version = config("META_API_VERSION", default="v24.0", cast=str).strip() or "v24.0"
        self.meta_ad_id = config("META_AD_ID", default="", cast=str).strip() or None
        self.facebook_page_id = config("FB_PAGE_ID", default="", cast=str).strip() or None
        self.instagram_user_id = config("INSTAGRAM_USER_ID", default="", cast=str).strip() or None
        self.youtube_channel_id = config("YOUTUBE_CHANNEL_ID", default="", cast=str).strip() or None
        self.instagram_media_insight_concurrency = config(
            "INSTAGRAM_MEDIA_INSIGHT_CONCURRENCY",
            default=5,
            cast=int,
        )
        self.instagram_follow_activity_concurrency = config(
            "INSTAGRAM_FOLLOW_ACTIVITY_CONCURRENCY",
            default=10,
            cast=int,
        )
        self.youtube_media_insight_concurrency = config(
            "YOUTUBE_MEDIA_INSIGHT_CONCURRENCY",
            default=5,
            cast=int,
        )
        self.tiktok_video_list_max_pages = config(
            "TIKTOK_VIDEO_LIST_MAX_PAGES",
            default=100,
            cast=int,
        )
        self.google_ads_client = None

    async def _load_managed_secret(self, secret_key: str) -> str:
        """Load and decrypt a managed secret from backend storage when present."""
        async with sqlite_async_session() as session:
            stored_secret = await session.get(ManagedSecret, secret_key)
            if stored_secret is None:
                return ""
            return decrypt_secret(stored_secret.secret_value).strip()

    async def _store_managed_secret(self, secret_key: str, secret_value: str, description: str) -> None:
        """Encrypt and persist a managed secret from an ETL helper."""
        async with sqlite_async_session() as session:
            stored_secret = await session.get(ManagedSecret, secret_key)
            timestamp = datetime.now()
            encrypted_value = encrypt_secret(secret_value)
            if stored_secret is None:
                session.add(
                    ManagedSecret(
                        secret_key=secret_key,
                        secret_value=encrypted_value,
                        description=description,
                        created_at=timestamp,
                        updated_at=timestamp,
                    )
                )
            else:
                stored_secret.secret_value = encrypted_value
                stored_secret.description = description
                stored_secret.updated_at = timestamp
            await session.commit()

    async def _build_google_ads_client(self) -> GoogleAdsClient:
        """Create a Google Ads client using the configured service account only."""
        if not config("GOOGLE_ADS_SA", default="", cast=str).strip():
            raise ValueError("GOOGLE_ADS_SA is required for Google Ads service-account auth.")
        try:
            credentials = ServiceAccountCredentials.from_service_account_info(
                load_service_account_info("GOOGLE_ADS_SA"),
                scopes=["https://www.googleapis.com/auth/adwords"],
            )
        except (ValueError, TypeError, KeyError, AttributeError, OSError):
            # Credential parser errors must not expose the supplied JSON/key.
            raise ValueError(
                "GOOGLE_ADS_SA must contain valid service-account JSON "
                "or a readable path to a service-account JSON file."
            ) from None
        return GoogleAdsClient(
            credentials=credentials,
            login_customer_id=self.google_ads_login_customer_id,
            use_proto_plus=True,
        )


    async def fetch_facebook_ads_metrics(self, start_date: date, end_date: date) -> list[dict]:
        """Fetch Meta Ads Insights metrics by ad for the requested date range."""
        return await self._fetch_facebook_ads_metrics_impl(
            start_date, end_date, config=config, normalize_meta_ad_account_id=normalize_meta_ad_account_id,
            extract_meta_leads=extract_meta_leads, httpx=httpx, json=json,
        )
