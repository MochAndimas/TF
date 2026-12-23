"""Facebook Page insights and media extraction."""

from __future__ import annotations

import asyncio
from datetime import date, timedelta

from decouple import config
import httpx


class FacebookPageExtractorMixin:
    """Facebook Page account and media extraction methods."""

    async def fetch_facebook_page_insights(self, start_date: date, end_date: date) -> list[dict]:
        """Fetch Facebook Page daily insight metrics for the requested date range."""
        meta_access_token = await self._load_managed_secret("meta_ads_access_token")
        if not meta_access_token:
            meta_access_token = config("META_ADS_ACCESS_TOKEN", default="", cast=str).strip()

        if not meta_access_token or not self.facebook_page_id:
            raise ValueError(
                "Facebook Page credentials are not fully configured. "
                "Required: managed secret `meta_ads_access_token` and env `FB_PAGE_ID`."
            )

        base_url = f"https://graph.facebook.com/{self.meta_api_version}"
        metric_columns = [
            "page_fans",
            "page_fan_adds",
            "page_fan_removes",
            "page_impressions",
            "page_impressions_unique",
            "page_impressions_paid",
            "page_impressions_organic_v2",
            "page_post_engagements",
            "page_video_views",
            "page_video_view_time",
            "page_views_total",
        ]
        reaction_columns = [
            "reaction_like",
            "reaction_love",
            "reaction_wow",
            "reaction_haha",
            "reaction_sorry",
            "reaction_anger",
        ]
        rows_by_date = {
            target_date: {
                "page_id": self.facebook_page_id,
                "date": target_date.isoformat(),
                **{column: 0 for column in metric_columns + reaction_columns},
            }
            for target_date in self._iter_dates(start_date, end_date)
        }
        metric_aliases = {
            "page_fans": ("page_follows", "page_fans"),
            "page_fan_adds": ("page_daily_follows", "page_fan_adds"),
            "page_fan_removes": ("page_daily_unfollows", "page_fan_removes"),
            "page_impressions": ("page_posts_impressions", "page_impressions"),
            "page_impressions_unique": ("page_impressions_unique",),
            "page_impressions_paid": ("page_posts_impressions_paid", "page_impressions_paid"),
            "page_impressions_organic_v2": ("page_posts_impressions_organic", "page_impressions_organic_v2", "page_impressions_organic"),
            "page_post_engagements": ("page_post_engagements",),
            "page_video_views": ("page_video_views",),
            "page_video_view_time": ("page_video_view_time",),
            "page_views_total": ("page_views_total",),
            "page_actions_post_reactions_total": ("page_actions_post_reactions_total",),
        }
        fetched_metric_count = 0

        async with httpx.AsyncClient(timeout=120) as client:
            access_token = await self._resolve_facebook_page_access_token(
                client=client,
                base_url=base_url,
                user_access_token=meta_access_token,
            )
            for target_name, candidates in metric_aliases.items():
                for metric_name in candidates:
                    values_by_date = await self._fetch_facebook_page_metric_values(
                        client=client,
                        base_url=base_url,
                        access_token=access_token,
                        metric_name=metric_name,
                        start_date=start_date,
                        end_date=end_date,
                    )
                    resolved = False
                    for metric_date, value in values_by_date.items():
                        if metric_date not in rows_by_date:
                            continue
                        if target_name == "page_actions_post_reactions_total":
                            reaction_values = value if isinstance(value, dict) else {}
                            for reaction_key, column in {
                                "like": "reaction_like",
                                "love": "reaction_love",
                                "wow": "reaction_wow",
                                "haha": "reaction_haha",
                                "sorry": "reaction_sorry",
                                "anger": "reaction_anger",
                            }.items():
                                rows_by_date[metric_date][column] = int(float(reaction_values.get(reaction_key) or 0))
                        else:
                            rows_by_date[metric_date][target_name] = int(float(value or 0))
                        resolved = True
                    if resolved:
                        fetched_metric_count += 1
                        break

        if fetched_metric_count == 0:
            raise ValueError(
                "Facebook Page insights request returned no usable metrics. "
                "Make sure `meta_ads_access_token` can resolve a Page Access Token for `FB_PAGE_ID` "
                "and has pages_read_engagement/read_insights permissions."
            )

        return [rows_by_date[target_date] for target_date in sorted(rows_by_date)]

    async def fetch_facebook_page_media_insights(self, start_date: date, end_date: date) -> list[dict]:
        """Fetch Facebook Page post/media lifetime insight snapshots for a date range."""
        meta_access_token = await self._load_managed_secret("meta_ads_access_token")
        if not meta_access_token:
            meta_access_token = config("META_ADS_ACCESS_TOKEN", default="", cast=str).strip()

        if not meta_access_token or not self.facebook_page_id:
            raise ValueError(
                "Facebook Page media credentials are not fully configured. "
                "Required: managed secret `meta_ads_access_token` and env `FB_PAGE_ID`."
            )

        base_url = f"https://graph.facebook.com/{self.meta_api_version}"
        media_rows: list[dict] = []

        async with httpx.AsyncClient(timeout=120) as client:
            access_token = await self._resolve_facebook_page_access_token(
                client=client,
                base_url=base_url,
                user_access_token=meta_access_token,
            )
            request_url = f"{base_url}/{self.facebook_page_id}/posts"
            params = {
                "fields": (
                    "id,message,created_time,permalink_url,shares,"
                    "attachments{media_type,media,type}"
                ),
                "since": start_date.isoformat(),
                "until": (end_date + timedelta(days=1)).isoformat(),
                "access_token": access_token,
                "limit": 100,
            }
            reached_older_post = False
            while request_url:
                response = await client.get(request_url, params=params)
                if response.status_code >= 400:
                    self._raise_facebook_api_error(response, "page posts")
                payload = response.json()
                for post in payload.get("data", []):
                    parsed_created_time = self._parse_instagram_datetime(post.get("created_time"))
                    if parsed_created_time is None:
                        continue
                    post_date = parsed_created_time.date()
                    if post_date < start_date:
                        reached_older_post = True
                        continue
                    if post_date > end_date:
                        continue

                    post_id = str(post.get("id") or "").strip()
                    if not post_id:
                        continue
                    attachment = self._facebook_primary_attachment(post)
                    media_rows.append(
                        {
                            "page_id": self.facebook_page_id,
                            "date": post_date.isoformat(),
                            "post_id": post_id,
                            "post_type": str(
                                attachment.get("media_type")
                                or attachment.get("type")
                                or "UNKNOWN"
                            ).strip().upper(),
                            "status_type": attachment.get("type"),
                            "created_time": parsed_created_time.isoformat(),
                            "message": post.get("message"),
                            "permalink_url": post.get("permalink_url"),
                            "full_picture": self._facebook_attachment_image_url(attachment),
                            "likes": 0,
                            "comments": 0,
                            "shares": int(float((post.get("shares") or {}).get("count") or 0)),
                            "reaction_like": 0,
                            "reaction_love": 0,
                            "reaction_wow": 0,
                            "reaction_haha": 0,
                            "reaction_sorry": 0,
                            "reaction_anger": 0,
                            "post_media_view": 0,
                            "post_clicks": 0,
                            "post_video_views": 0,
                            "post_video_view_time": 0,
                            "post_video_avg_time_watched": 0,
                            "post_video_length": 0,
                            "total_engagement": 0,
                        }
                    )

                if reached_older_post:
                    break
                request_url = payload.get("paging", {}).get("next")
                params = None

            semaphore = asyncio.Semaphore(max(1, self.instagram_media_insight_concurrency))

            async def enrich_post(row: dict) -> dict:
                async with semaphore:
                    social_counts = await self._fetch_facebook_post_social_counts(
                        client=client,
                        base_url=base_url,
                        post_id=row["post_id"],
                        access_token=access_token,
                    )
                    insights = await self._fetch_facebook_post_insight_metrics(
                        client=client,
                        base_url=base_url,
                        post_id=row["post_id"],
                        access_token=access_token,
                    )
                    enriched = dict(row)
                    enriched["likes"] = int(social_counts.get("likes") or 0)
                    enriched["comments"] = int(social_counts.get("comments") or 0)
                    for metric in (
                        "reaction_like",
                        "reaction_love",
                        "reaction_wow",
                        "reaction_haha",
                        "reaction_sorry",
                        "reaction_anger",
                        "post_media_view",
                        "post_clicks",
                        "post_video_views",
                        "post_video_view_time",
                        "post_video_avg_time_watched",
                        "post_video_length",
                    ):
                        enriched[metric] = int(insights.get(metric) or 0)
                    if not enriched["reaction_like"]:
                        enriched["reaction_like"] = int(enriched["likes"])
                    reaction_total = sum(
                        int(enriched.get(metric) or 0)
                        for metric in (
                            "reaction_like",
                            "reaction_love",
                            "reaction_wow",
                            "reaction_haha",
                            "reaction_sorry",
                            "reaction_anger",
                        )
                    )
                    enriched["total_engagement"] = (
                        max(int(enriched["likes"]), reaction_total)
                        + int(enriched["comments"])
                        + int(enriched["shares"])
                    )
                    return enriched

            if media_rows:
                media_rows = list(await asyncio.gather(*(enrich_post(row) for row in media_rows)))

        return sorted(media_rows, key=lambda row: (row["date"], row["post_id"]))

    @staticmethod
    def _facebook_primary_attachment(post: dict) -> dict:
        """Return the first attachment from a Page post Graph API payload."""
        attachments = post.get("attachments") or {}
        data = attachments.get("data") if isinstance(attachments, dict) else None
        if not isinstance(data, list) or not data or not isinstance(data[0], dict):
            return {}
        return data[0]

    @staticmethod
    def _facebook_attachment_image_url(attachment: dict) -> str | None:
        """Extract the image URL from a nested Page post attachment payload."""
        media = attachment.get("media") or {}
        image = media.get("image") if isinstance(media, dict) else None
        if not isinstance(image, dict):
            return None
        image_url = str(image.get("src") or "").strip()
        return image_url or None

    def _facebook_metric_date(self, end_time: str | None) -> date | None:
        parsed = self._parse_instagram_datetime(end_time)
        if parsed is None:
            return None
        return (parsed - timedelta(days=1)).date()

    async def _resolve_facebook_page_access_token(
        self,
        *,
        client: httpx.AsyncClient,
        base_url: str,
        user_access_token: str,
    ) -> str:
        """Resolve a Page Access Token from the stored Meta user token when possible."""
        stored_page_token = await self._load_managed_secret("facebook_page_access_token")
        if stored_page_token:
            return stored_page_token

        fallback_page_token = config("FB_PAGE_ACCESS_TOKEN", default="", cast=str).strip()
        if fallback_page_token:
            return fallback_page_token

        response = await client.get(
            f"{base_url}/{self.facebook_page_id}",
            params={
                "fields": "access_token",
                "access_token": user_access_token,
            },
        )
        if response.status_code < 400:
            page_token = response.json().get("access_token")
            if page_token:
                return page_token

        response = await client.get(
            f"{base_url}/me/accounts",
            params={
                "fields": "id,access_token",
                "access_token": user_access_token,
                "limit": 100,
            },
        )
        if response.status_code < 400:
            for page in response.json().get("data", []):
                if str(page.get("id")) == str(self.facebook_page_id) and page.get("access_token"):
                    return str(page["access_token"])

        raise ValueError(
            "Could not resolve a Facebook Page Access Token from `meta_ads_access_token`. "
            "Generate a token with `pages_show_list`, `pages_read_engagement`, and `read_insights`, "
            "or store `facebook_page_access_token` / `FB_PAGE_ACCESS_TOKEN`."
        )

    async def _fetch_facebook_page_metric_values(
        self,
        *,
        client: httpx.AsyncClient,
        base_url: str,
        access_token: str,
        metric_name: str,
        start_date: date,
        end_date: date,
    ) -> dict[date, object]:
        """Fetch one Page Insights metric in safe date chunks."""
        values_by_date: dict[date, object] = {}
        for window_start, window_end in self._iter_date_windows(start_date, end_date, max_days=90):
            response = await client.get(
                f"{base_url}/{self.facebook_page_id}/insights",
                params={
                    "metric": metric_name,
                    "period": "day",
                    "since": window_start.isoformat(),
                    "until": (window_end + timedelta(days=1)).isoformat(),
                    "access_token": access_token,
                },
            )
            if response.status_code >= 400:
                return {}
            payload = response.json()
            for metric_payload in payload.get("data", []):
                for item in metric_payload.get("values", []):
                    metric_date = self._facebook_metric_date(item.get("end_time"))
                    if metric_date is not None:
                        values_by_date[metric_date] = item.get("value") or 0
        return values_by_date

    @staticmethod
    def _raise_facebook_api_error(response: httpx.Response, context: str) -> None:
        try:
            payload = response.json()
        except ValueError:
            payload = {}
        error_payload = payload.get("error", {}) if isinstance(payload, dict) else {}
        if isinstance(error_payload, dict):
            message = error_payload.get("message") or error_payload.get("error_user_msg")
        else:
            message = None
        raise ValueError(f"Facebook {context} request failed ({response.status_code}): {message or 'Unknown error'}")

    @staticmethod
    def _facebook_summary_count(edge_payload: dict | None) -> int:
        summary = (edge_payload or {}).get("summary") or {}
        return int(float(summary.get("total_count") or 0))

    async def _fetch_facebook_post_insight_metrics(
        self,
        *,
        client: httpx.AsyncClient,
        base_url: str,
        post_id: str,
        access_token: str,
    ) -> dict[str, int]:
        """Fetch lifetime Facebook post insight metrics, tolerating unavailable metrics."""
        if not post_id:
            return {}
        metric_aliases = {
            "post_media_view": ("post_media_view",),
            "post_clicks": ("post_clicks",),
            "post_video_views": ("post_video_views",),
            "post_video_view_time": ("post_video_view_time",),
            "post_video_avg_time_watched": ("post_video_avg_time_watched",),
            "post_video_length": ("post_video_length",),
            "post_reactions_by_type_total": ("post_reactions_by_type_total",),
        }
        totals: dict[str, int] = {}
        for target_name, candidates in metric_aliases.items():
            for metric in candidates:
                response = await client.get(
                    f"{base_url}/{post_id}/insights",
                    params={
                        "metric": metric,
                        "access_token": access_token,
                    },
                )
                if response.status_code >= 400:
                    continue
                payload = response.json()
                resolved = False
                for metric_payload in payload.get("data", []):
                    values = metric_payload.get("values") or []
                    value = values[0].get("value") if values else 0
                    if target_name == "post_reactions_by_type_total":
                        reaction_values = value if isinstance(value, dict) else {}
                        for reaction_key, column in {
                            "like": "reaction_like",
                            "love": "reaction_love",
                            "wow": "reaction_wow",
                            "haha": "reaction_haha",
                            "sorry": "reaction_sorry",
                            "anger": "reaction_anger",
                        }.items():
                            totals[column] = int(float(reaction_values.get(reaction_key) or 0))
                    else:
                        totals[target_name] = int(float(value or 0))
                    resolved = True
                if resolved:
                    break
        return totals

    async def _fetch_facebook_post_social_counts(
        self,
        *,
        client: httpx.AsyncClient,
        base_url: str,
        post_id: str,
        access_token: str,
    ) -> dict[str, int]:
        """Fetch optional Facebook post social counters without failing the media ETL."""
        if not post_id:
            return {}
        totals: dict[str, int] = {}
        for edge, target_name in (("likes", "likes"), ("comments", "comments")):
            response = await client.get(
                f"{base_url}/{post_id}/{edge}",
                params={
                    "summary": "true",
                    "limit": 0,
                    "access_token": access_token,
                },
            )
            if response.status_code >= 400:
                continue
            payload = response.json()
            totals[target_name] = self._facebook_summary_count(payload)
        return totals

