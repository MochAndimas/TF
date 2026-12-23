"""Google and Meta advertising extraction methods."""

from __future__ import annotations

import asyncio
from datetime import date


class AdsExtractorMixin:
    """Fetch ad metrics while preserving the facade configuration hooks."""

    async def fetch_google_ads_metrics(self, start_date: date, end_date: date) -> list[dict]:
        """Fetch Google Ads metrics by ad for the requested date range."""
        if self.google_ads_client is None:
            self.google_ads_client = await self._build_google_ads_client()

        if self.google_ads_client is None or not self.google_ads_customer_id:
            raise ValueError(
                "Google Ads credentials are not fully configured. "
                "Set GOOGLE_ADS_CUSTOMER_ID and GOOGLE_ADS_SA. "
                "Set GOOGLE_ADS_LOGIN_CUSTOMER_ID when accessing through an MCC."
            )

        standard_query = f"""
            SELECT
              segments.date,
              campaign.id,
              campaign.name,
              ad_group.name,
              ad_group_ad.ad.id,
              metrics.cost_micros,
              metrics.impressions,
              metrics.clicks,
              metrics.conversions
            FROM ad_group_ad
            WHERE segments.date BETWEEN '{start_date.isoformat()}' AND '{end_date.isoformat()}'
              AND campaign.advertising_channel_type != 'PERFORMANCE_MAX'
              AND campaign.status != 'REMOVED'
              AND ad_group.status != 'REMOVED'
              AND ad_group_ad.status != 'REMOVED'
        """

        pmax_query = f"""
            SELECT
              segments.date,
              campaign.id,
              campaign.name,
              metrics.cost_micros,
              metrics.impressions,
              metrics.clicks,
              metrics.conversions
            FROM campaign
            WHERE segments.date BETWEEN '{start_date.isoformat()}' AND '{end_date.isoformat()}'
              AND campaign.advertising_channel_type = 'PERFORMANCE_MAX'
              AND campaign.status != 'REMOVED'
        """

        def _request() -> list[dict]:
            service = self.google_ads_client.get_service("GoogleAdsService")
            parsed_rows: list[dict] = []

            standard_stream = service.search_stream(
                customer_id=self.google_ads_customer_id,
                query=standard_query,
            )
            for batch in standard_stream:
                for row in batch.results:
                    parsed_rows.append(
                        {
                            "date": str(row.segments.date),
                            "campaign_id": str(row.campaign.id),
                            "campaign_name": row.campaign.name or "-",
                            "ad_group": row.ad_group.name or "-",
                            "ad_name": str(row.ad_group_ad.ad.id or "-"),
                            "cost": float(row.metrics.cost_micros or 0) / 1_000_000,
                            "impressions": int(row.metrics.impressions or 0),
                            "clicks": int(row.metrics.clicks or 0),
                            "leads": int(round(float(row.metrics.conversions or 0))),
                        }
                    )

            pmax_stream = service.search_stream(
                customer_id=self.google_ads_customer_id,
                query=pmax_query,
            )
            for batch in pmax_stream:
                for row in batch.results:
                    parsed_rows.append(
                        {
                            "date": str(row.segments.date),
                            "campaign_id": str(row.campaign.id),
                            "campaign_name": row.campaign.name or "-",
                            "ad_group": "pmax",
                            "ad_name": "pmax",
                            "cost": float(row.metrics.cost_micros or 0) / 1_000_000,
                            "impressions": int(row.metrics.impressions or 0),
                            "clicks": int(row.metrics.clicks or 0),
                            "leads": int(round(float(row.metrics.conversions or 0))),
                        }
                    )
            return parsed_rows

        return await asyncio.to_thread(_request)

    async def _fetch_facebook_ads_metrics_impl(
        self, start_date: date, end_date: date, *,
        config, normalize_meta_ad_account_id, extract_meta_leads, httpx, json,
    ) -> list[dict]:
        """Fetch Meta Ads Insights metrics by ad for the requested date range."""
        meta_ad_account_id = normalize_meta_ad_account_id(self.meta_ad_id)
        access_token = await self._load_managed_secret("meta_ads_access_token")
        if not access_token:
            access_token = config("META_ACCESS_TOKEN", default="", cast=str).strip()

        if not meta_ad_account_id or not access_token:
            raise ValueError(
                "Meta Ads credentials are not fully configured. "
                "Required env vars: META_AD_ID and stored `meta_ads_access_token` "
                "or fallback `META_ACCESS_TOKEN`."
            )

        fields = ",".join(
            [
                "date_start",
                "date_stop",
                "campaign_id",
                "campaign_name",
                "adset_name",
                "ad_name",
                "spend",
                "impressions",
                "clicks",
                "actions",
            ]
        )
        params = {
            "access_token": access_token,
            "level": "ad",
            "time_increment": 1,
            "action_attribution_windows": json.dumps(
                ["7d_click", "1d_view", "1d_ev"],
                separators=(",", ":"),
            ),
            "time_range": json.dumps(
                {"since": start_date.isoformat(), "until": end_date.isoformat()},
                separators=(",", ":"),
            ),
            "fields": fields,
            "limit": 500,
        }
        request_url = f"https://graph.facebook.com/{self.meta_api_version}/{meta_ad_account_id}/insights"
        parsed_rows: list[dict] = []

        async with httpx.AsyncClient(timeout=120) as client:
            while request_url:
                response = await client.get(request_url, params=params if request_url.endswith("/insights") else None)
                response.raise_for_status()
                payload = response.json()
                for row in payload.get("data", []):
                    parsed_rows.append(
                        {
                            "date": row.get("date_start"),
                            "campaign_id": str(row.get("campaign_id") or "-"),
                            "campaign_name": str(row.get("campaign_name") or "-"),
                            "ad_group": str(row.get("adset_name") or "-"),
                            "ad_name": str(row.get("ad_name") or "-"),
                            "cost": float(row.get("spend") or 0),
                            "impressions": int(float(row.get("impressions") or 0)),
                            "clicks": int(float(row.get("clicks") or 0)),
                            "leads": extract_meta_leads(row.get("actions")),
                        }
                    )
                request_url = payload.get("paging", {}).get("next")
                params = None

        return parsed_rows
