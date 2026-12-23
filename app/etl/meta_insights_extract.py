"""Instagram and Facebook Page insights extraction."""

from __future__ import annotations

import asyncio
from datetime import date, datetime, timedelta
from zoneinfo import ZoneInfo

from decouple import config
import httpx

from app.etl.facebook_page_extract import FacebookPageExtractorMixin


class MetaInsightsExtractorMixin(FacebookPageExtractorMixin):
    """Extract organic Instagram and Facebook Page insights."""

    async def fetch_instagram_insights(
        self,
        start_date: date,
        end_date: date,
        cached_follow_activity: dict[date, dict[str, int]] | None = None,
        cached_media_totals: dict[date, dict[str, int]] | None = None,
    ) -> list[dict]:
        """Fetch Instagram daily insight metrics for the requested date range."""
        access_token = await self._load_managed_secret("instagram_access_token")
        if not access_token:
            access_token = config("INSTAGRAM_ACCESS_TOKEN", default="", cast=str).strip()

        if not access_token:
            raise ValueError(
                "Instagram credentials are not fully configured. "
                "Store `instagram_access_token` from the Instagram Token page "
                "or set fallback `INSTAGRAM_ACCESS_TOKEN`."
            )

        base_url = f"https://graph.instagram.com/{self.meta_api_version}"
        rows_by_date = {
            target_date: {
                "date": target_date.isoformat(),
                "total_followers": 0,
                "new_followers": 0,
                "unfollowers": 0,
                "total_engagement": 0,
                "likes": 0,
                "comments": 0,
                "shares": 0,
                "saves": 0,
            }
            for target_date in self._iter_dates(start_date, end_date)
        }

        async with httpx.AsyncClient(timeout=120) as client:
            profile = await self._fetch_instagram_profile(
                client=client,
                base_url=base_url,
                access_token=access_token,
            )
            instagram_user_path = self.instagram_user_id or "me"
            if instagram_user_path != "me" and not str(instagram_user_path).strip():
                raise ValueError("Instagram user id is missing. Set `INSTAGRAM_USER_ID` or validate the stored token.")

            total_followers = int(float(profile.get("followers_count") or 0))
            for row in rows_by_date.values():
                row["total_followers"] = total_followers

            metric_values = await self._fetch_instagram_account_metric_values(
                client=client,
                base_url=base_url,
                instagram_user_path=instagram_user_path,
                access_token=access_token,
                start_date=start_date,
                end_date=end_date,
            )
            for metric_name, values_by_date in metric_values.items():
                target_column = "new_followers" if metric_name == "follower_count" else metric_name
                if target_column == "saved":
                    target_column = "saves"
                for metric_date, value in values_by_date.items():
                    if metric_date in rows_by_date and target_column in rows_by_date[metric_date]:
                        rows_by_date[metric_date][target_column] = int(float(value or 0))

            for metric_date, totals in (cached_media_totals or {}).items():
                if metric_date not in rows_by_date:
                    continue
                for column in ("likes", "comments", "shares", "saves"):
                    rows_by_date[metric_date][column] = int(totals.get(column) or 0)

            follow_activity = dict(cached_follow_activity or {})
            uncached_dates = [
                target_date
                for target_date in self._iter_dates(start_date, end_date)
                if target_date not in follow_activity
            ]
            if uncached_dates:
                follow_activity.update(
                    await self._fetch_instagram_follow_activity_values(
                        client=client,
                        base_url=base_url,
                        instagram_user_path=instagram_user_path,
                        access_token=access_token,
                        start_date=start_date,
                        end_date=end_date,
                        target_dates=uncached_dates,
                    )
                )
            for metric_date, values in follow_activity.items():
                if metric_date not in rows_by_date:
                    continue
                if "followers" in values:
                    rows_by_date[metric_date]["new_followers"] = int(values["followers"] or 0)
                if "unfollowers" in values:
                    rows_by_date[metric_date]["unfollowers"] = int(values["unfollowers"] or 0)

            missing_engagement_columns = [
                column
                for column in ("likes", "comments", "shares", "saves")
                if not any(row[column] for row in rows_by_date.values())
            ]
            if missing_engagement_columns:
                media_totals = await self._fetch_instagram_media_engagement_totals(
                    client=client,
                    base_url=base_url,
                    instagram_user_path=instagram_user_path,
                    access_token=access_token,
                    start_date=start_date,
                    end_date=end_date,
                )
                for metric_date, totals in media_totals.items():
                    if metric_date not in rows_by_date:
                        continue
                    for column in missing_engagement_columns:
                        rows_by_date[metric_date][column] = int(totals.get(column) or 0)

        for row in rows_by_date.values():
            if not row["total_engagement"]:
                row["total_engagement"] = (
                    int(row["likes"])
                    + int(row["comments"])
                    + int(row["shares"])
                    + int(row["saves"])
                )

        return [rows_by_date[target_date] for target_date in sorted(rows_by_date)]


    async def fetch_instagram_media_insights(self, start_date: date, end_date: date) -> list[dict]:
        """Fetch Instagram post and reels media insight snapshots for a date range."""
        access_token = await self._load_managed_secret("instagram_access_token")
        if not access_token:
            access_token = config("INSTAGRAM_ACCESS_TOKEN", default="", cast=str).strip()

        if not access_token:
            raise ValueError(
                "Instagram credentials are not fully configured. "
                "Store `instagram_access_token` from the Instagram Token page "
                "or set fallback `INSTAGRAM_ACCESS_TOKEN`."
            )

        base_url = f"https://graph.instagram.com/{self.meta_api_version}"
        instagram_user_path = self.instagram_user_id or "me"
        media_rows: list[dict] = []

        async with httpx.AsyncClient(timeout=120) as client:
            request_url = f"{base_url}/{instagram_user_path}/media"
            params = {
                "fields": (
                    "id,caption,media_type,media_product_type,timestamp,permalink,"
                    "media_url,thumbnail_url,like_count,comments_count"
                ),
                "access_token": access_token,
                "limit": 100,
            }
            reached_older_media = False
            while request_url:
                response = await client.get(request_url, params=params)
                if response.status_code >= 400:
                    self._raise_instagram_api_error(response, "media")
                payload = response.json()
                for media in payload.get("data", []):
                    parsed_timestamp = self._parse_instagram_datetime(media.get("timestamp"))
                    if parsed_timestamp is None:
                        continue
                    media_date = parsed_timestamp.date()
                    if media_date < start_date:
                        reached_older_media = True
                        continue
                    if media_date > end_date:
                        continue

                    normalized_product_type = self._instagram_media_product_type(media)
                    if normalized_product_type not in {"FEED", "REELS"}:
                        continue

                    media_rows.append(
                        {
                            "date": media_date.isoformat(),
                            "media_id": str(media.get("id") or "").strip(),
                            "media_type": str(media.get("media_type") or "").strip().upper() or "UNKNOWN",
                            "media_product_type": normalized_product_type,
                            "timestamp": parsed_timestamp.isoformat(),
                            "caption": media.get("caption"),
                            "permalink": media.get("permalink"),
                            "media_url": media.get("media_url"),
                            "thumbnail_url": media.get("thumbnail_url"),
                            "likes": int(float(media.get("like_count") or 0)),
                            "comments": int(float(media.get("comments_count") or 0)),
                            "shares": 0,
                            "saves": 0,
                            "reach": 0,
                            "views": 0,
                            "reels_watch_time": 0,
                            "reels_avg_watch_time": 0,
                            "profile_visits": 0,
                            "follows": 0,
                            "total_engagement": 0,
                        }
                    )

                if reached_older_media:
                    break
                request_url = payload.get("paging", {}).get("next")
                params = None

            semaphore = asyncio.Semaphore(max(1, self.instagram_media_insight_concurrency))

            async def enrich_media(row: dict) -> dict:
                async with semaphore:
                    insights = await self._fetch_instagram_media_insight_metrics(
                        client=client,
                        base_url=base_url,
                        media_id=row["media_id"],
                        access_token=access_token,
                    )
                    enriched = dict(row)
                    for metric in (
                        "shares",
                        "saves",
                        "reach",
                        "views",
                        "reels_watch_time",
                        "reels_avg_watch_time",
                        "profile_visits",
                        "follows",
                    ):
                        enriched[metric] = int(insights.get(metric) or 0)
                    if enriched["media_product_type"] != "FEED":
                        enriched["profile_visits"] = 0
                        enriched["follows"] = 0
                    if enriched["media_product_type"] != "REELS":
                        enriched["reels_watch_time"] = 0
                        enriched["reels_avg_watch_time"] = 0
                    enriched["total_engagement"] = (
                        int(enriched["likes"])
                        + int(enriched["comments"])
                        + int(enriched["shares"])
                        + int(enriched["saves"])
                    )
                    return enriched

            if media_rows:
                media_rows = list(await asyncio.gather(*(enrich_media(row) for row in media_rows)))

        return sorted(media_rows, key=lambda row: (row["date"], row["media_id"]))




    @staticmethod
    def _instagram_media_product_type(media: dict) -> str:
        product_type = str(media.get("media_product_type") or "").strip().upper()
        media_type = str(media.get("media_type") or "").strip().upper()
        if product_type == "REELS":
            return "REELS"
        if product_type == "FEED":
            return "FEED"
        if media_type in {"IMAGE", "VIDEO", "CAROUSEL_ALBUM"}:
            return "FEED"
        return product_type or media_type or "UNKNOWN"

    @staticmethod
    def _iter_dates(start_date: date, end_date: date):
        current_date = start_date
        while current_date <= end_date:
            yield current_date
            current_date += timedelta(days=1)

    @staticmethod
    def _instagram_day_timestamp(target_date: date) -> int:
        """Return the Unix timestamp for midnight in the reporting timezone."""
        reporting_timezone = ZoneInfo("Asia/Jakarta")
        return int(
            datetime.combine(
                target_date,
                datetime.min.time(),
                tzinfo=reporting_timezone,
            ).timestamp()
        )

    async def _fetch_instagram_profile(
        self,
        *,
        client: httpx.AsyncClient,
        base_url: str,
        access_token: str,
    ) -> dict:
        response = await client.get(
            f"{base_url}/me",
            params={
                "fields": "id,username,account_type,followers_count",
                "access_token": access_token,
            },
        )
        if response.status_code >= 400:
            self._raise_instagram_api_error(response, "profile")
        return response.json()

    async def _fetch_instagram_account_metric_values(
        self,
        *,
        client: httpx.AsyncClient,
        base_url: str,
        instagram_user_path: str,
        access_token: str,
        start_date: date,
        end_date: date,
    ) -> dict[str, dict[date, int]]:
        metric_aliases = {
            "follower_count": ("follower_count",),
            "total_interactions": ("total_interactions",),
            "likes": ("likes",),
            "comments": ("comments",),
            "shares": ("shares",),
            "saves": ("saves", "saved"),
        }
        metric_values: dict[str, dict[date, int]] = {}
        date_windows = list(self._iter_date_windows(start_date, end_date, max_days=30))

        for target_name, candidate_metrics in metric_aliases.items():
            for candidate_metric in candidate_metrics:
                values_by_date: dict[date, int] = {}
                candidate_supported = True
                for window_start, window_end in date_windows:
                    response = await client.get(
                        f"{base_url}/{instagram_user_path}/insights",
                        params={
                            "metric": candidate_metric,
                            "period": "day",
                            "since": self._instagram_day_timestamp(window_start),
                            "until": self._instagram_day_timestamp(window_end + timedelta(days=1)),
                            "access_token": access_token,
                        },
                    )
                    if response.status_code >= 400:
                        candidate_supported = False
                        break
                    payload = response.json()
                    for metric_payload in payload.get("data", []):
                        for item in metric_payload.get("values", []):
                            metric_date = self._instagram_metric_date(item.get("end_time"))
                            if metric_date is None:
                                continue
                            values_by_date[metric_date] = int(float(item.get("value") or 0))
                if not candidate_supported:
                    continue
                if values_by_date:
                    metric_values[target_name] = values_by_date
                    break
        return metric_values

    async def _fetch_instagram_follow_activity_values(
        self,
        *,
        client: httpx.AsyncClient,
        base_url: str,
        instagram_user_path: str,
        access_token: str,
        start_date: date,
        end_date: date,
        target_dates: list[date] | None = None,
    ) -> dict[date, dict[str, int]]:
        semaphore = asyncio.Semaphore(max(1, self.instagram_follow_activity_concurrency))
        requested_dates = sorted(
            set(target_dates or list(self._iter_dates(start_date, end_date)))
        )
        if not requested_dates:
            return {}

        results: dict[date, dict[str, int]] = {}
        for date_chunk in self._chunk_instagram_follow_dates(requested_dates):
            anchor_date = date_chunk[0] - timedelta(days=7)
            boundaries = sorted(
                {
                    boundary
                    for target_date in date_chunk
                    for boundary in (target_date - timedelta(days=1), target_date)
                }
            )

            async def fetch_cumulative(
                boundary_date: date,
                *,
                chunk_anchor: date = anchor_date,
            ) -> tuple[date, dict[str, int]]:
                async with semaphore:
                    response = await client.get(
                        f"{base_url}/{instagram_user_path}/insights",
                        params={
                            "metric": "follows_and_unfollows",
                            "period": "day",
                            "metric_type": "total_value",
                            "breakdown": "follow_type",
                            "since": self._instagram_day_timestamp(chunk_anchor),
                            "until": self._instagram_day_timestamp(boundary_date + timedelta(days=1)),
                            "access_token": access_token,
                        },
                    )
                if response.status_code >= 400:
                    self._raise_instagram_api_error(
                        response,
                        f"follows_and_unfollows through {boundary_date.isoformat()}",
                    )
                totals = self._parse_instagram_follow_breakdown(response.json())
                return boundary_date, {
                    "followers": int(totals.get("followers") or 0),
                    "unfollowers": int(totals.get("unfollowers") or 0),
                }

            cumulative = dict(
                await asyncio.gather(*(fetch_cumulative(boundary) for boundary in boundaries))
            )
            for target_date in date_chunk:
                previous = cumulative[target_date - timedelta(days=1)]
                current = cumulative[target_date]
                daily_totals = {
                    metric: current[metric] - previous[metric]
                    for metric in ("followers", "unfollowers")
                }
                if any(value < 0 for value in daily_totals.values()):
                    raise ValueError(
                        "Instagram follows_and_unfollows returned inconsistent cumulative totals "
                        f"for {target_date.isoformat()}."
                    )
                results[target_date] = daily_totals

        return results

    @staticmethod
    def _chunk_instagram_follow_dates(
        requested_dates: list[date],
        *,
        max_span_days: int = 82,
    ) -> list[list[date]]:
        """Chunk dates so a seven-day baseline keeps each Meta window under 90 days."""
        chunks: list[list[date]] = []
        for target_date in sorted(set(requested_dates)):
            if not chunks or (target_date - chunks[-1][0]).days > max_span_days:
                chunks.append([target_date])
            else:
                chunks[-1].append(target_date)
        return chunks

    @staticmethod
    def _parse_instagram_follow_breakdown(payload: dict) -> dict[str, int]:
        """Parse follows/unfollows totals from a total_value breakdown response."""
        totals: dict[str, int] = {}
        for metric_payload in payload.get("data", []):
            total_value = metric_payload.get("total_value") or {}
            for breakdown in total_value.get("breakdowns", []) or []:
                for result in breakdown.get("results", []) or []:
                    dimension_values = result.get("dimension_values") or []
                    follow_type = str(dimension_values[0] if dimension_values else "").upper()
                    value = int(float(result.get("value") or 0))
                    if follow_type == "FOLLOWER":
                        totals["followers"] = value
                    elif follow_type in {"NON_FOLLOWER", "UNFOLLOWER"}:
                        totals["unfollowers"] = value
        return totals

    @staticmethod
    def _parse_instagram_datetime(value: str | None) -> datetime | None:
        if not value:
            return None
        normalized = str(value).replace("Z", "+00:00")
        if len(normalized) >= 5 and normalized[-5] in {"+", "-"} and normalized[-3] != ":":
            normalized = f"{normalized[:-2]}:{normalized[-2:]}"
        try:
            return datetime.fromisoformat(normalized)
        except ValueError:
            return None

    def _instagram_metric_date(self, end_time: str | None) -> date | None:
        parsed = self._parse_instagram_datetime(end_time)
        if parsed is None:
            return None
        return parsed.date()




    @staticmethod
    def _iter_date_windows(start_date: date, end_date: date, *, max_days: int):
        window_start = start_date
        while window_start <= end_date:
            window_end = min(window_start + timedelta(days=max_days - 1), end_date)
            yield window_start, window_end
            window_start = window_end + timedelta(days=1)

    async def _fetch_instagram_media_engagement_totals(
        self,
        *,
        client: httpx.AsyncClient,
        base_url: str,
        instagram_user_path: str,
        access_token: str,
        start_date: date,
        end_date: date,
    ) -> dict[date, dict[str, int]]:
        totals = {
            target_date: {"likes": 0, "comments": 0, "shares": 0, "saves": 0}
            for target_date in self._iter_dates(start_date, end_date)
        }
        request_url = f"{base_url}/{instagram_user_path}/media"
        params = {
            "fields": "id,timestamp,like_count,comments_count",
            "access_token": access_token,
            "limit": 100,
        }
        media_items: list[tuple[date, str]] = []
        reached_older_media = False
        while request_url:
            response = await client.get(request_url, params=params)
            if response.status_code >= 400:
                self._raise_instagram_api_error(response, "media")
            payload = response.json()
            for media in payload.get("data", []):
                timestamp = media.get("timestamp")
                if not timestamp:
                    continue
                parsed_timestamp = self._parse_instagram_datetime(timestamp)
                if parsed_timestamp is None:
                    continue
                media_date = parsed_timestamp.date()
                if media_date < start_date:
                    reached_older_media = True
                    continue
                if media_date > end_date:
                    continue
                totals[media_date]["likes"] += int(float(media.get("like_count") or 0))
                totals[media_date]["comments"] += int(float(media.get("comments_count") or 0))
                media_items.append((media_date, str(media.get("id") or "")))

            if reached_older_media:
                break
            request_url = payload.get("paging", {}).get("next")
            params = None

        semaphore = asyncio.Semaphore(max(1, self.instagram_media_insight_concurrency))

        async def fetch_one_media_insight(media_date: date, media_id: str) -> tuple[date, dict[str, int]]:
            async with semaphore:
                return media_date, await self._fetch_instagram_media_insights(
                    client=client,
                    base_url=base_url,
                    media_id=media_id,
                    access_token=access_token,
                )

        if media_items:
            insight_results = await asyncio.gather(
                *(fetch_one_media_insight(media_date, media_id) for media_date, media_id in media_items)
            )
            for media_date, insight_totals in insight_results:
                totals[media_date]["shares"] += int(insight_totals.get("shares") or 0)
                totals[media_date]["saves"] += int(insight_totals.get("saves") or 0)
        return totals

    @staticmethod
    def _raise_instagram_api_error(response: httpx.Response, context: str) -> None:
        try:
            payload = response.json()
        except ValueError:
            payload = {}
        error_payload = payload.get("error", {}) if isinstance(payload, dict) else {}
        if isinstance(error_payload, dict):
            message = error_payload.get("message") or error_payload.get("error_user_msg")
        else:
            message = None
        raise ValueError(f"Instagram {context} request failed ({response.status_code}): {message or 'Unknown error'}")



    async def _fetch_instagram_media_insights(
        self,
        *,
        client: httpx.AsyncClient,
        base_url: str,
        media_id: str,
        access_token: str,
    ) -> dict[str, int]:
        if not media_id:
            return {}
        totals: dict[str, int] = {}
        for metric in ("shares", "saves", "saved"):
            response = await client.get(
                f"{base_url}/{media_id}/insights",
                params={
                    "metric": metric,
                    "access_token": access_token,
                },
            )
            if response.status_code >= 400:
                continue
            payload = response.json()
            for metric_payload in payload.get("data", []):
                name = metric_payload.get("name")
                values = metric_payload.get("values") or []
                value = values[0].get("value") if values else 0
                if name == "saved":
                    name = "saves"
                if name in {"shares", "saves"}:
                    totals[name] = int(float(value or 0))
        return totals

    async def _fetch_instagram_media_insight_metrics(
        self,
        *,
        client: httpx.AsyncClient,
        base_url: str,
        media_id: str,
        access_token: str,
    ) -> dict[str, int]:
        """Fetch lifetime media insight metrics, tolerating unavailable metrics."""
        if not media_id:
            return {}
        metric_aliases = {
            "shares": ("shares",),
            "saves": ("saves", "saved"),
            "reach": ("reach",),
            "views": ("views",),
            "reels_watch_time": ("ig_reels_video_view_total_time",),
            "reels_avg_watch_time": ("ig_reels_avg_watch_time",),
            "profile_visits": ("profile_visits",),
            "follows": ("follows",),
        }
        totals: dict[str, int] = {}
        for target_name, candidates in metric_aliases.items():
            for metric in candidates:
                response = await client.get(
                    f"{base_url}/{media_id}/insights",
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
                    totals[target_name] = int(float(value or 0))
                    resolved = True
                if resolved:
                    break
        return totals



