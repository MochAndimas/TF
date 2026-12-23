"""App Store Connect analytics report extraction."""

from __future__ import annotations

import csv
import gzip
import io
import time
from datetime import date, datetime, timedelta, timezone

import httpx
from jose import jwt


def _apple_report_request_secret_key(access_type: str) -> str:
    normalized = access_type.lower()
    return f"apple_analytics_report_request_id_{normalized}"


APPLE_API_HISTORY_START_DATE = date(2024, 1, 1)


class AppleExtractorMixin:
    """Apple analytics methods shared with the main extractor."""

    def _build_apple_asc_token(self) -> str:
        """Create a short-lived App Store Connect API JWT."""
        missing = [
            name
            for name, value in (
                ("APPLE_ASC_KEY_ID", self.apple_asc_key_id),
                ("APPLE_ASC_ISSUER_ID", self.apple_asc_issuer_id),
                ("APPLE_ASC_PRIVATE_KEY", self.apple_asc_private_key),
                ("APPLE_ASC_APP_ID", self.apple_asc_app_id),
            )
            if not value
        ]
        if missing:
            raise ValueError(f"Missing App Store Connect configuration: {', '.join(missing)}")

        issued_at = int(time.time())
        return jwt.encode(
            {
                "iss": self.apple_asc_issuer_id,
                "iat": issued_at,
                "exp": issued_at + 600,
                "aud": "appstoreconnect-v1",
            },
            self.apple_asc_private_key,
            algorithm="ES256",
            headers={"kid": self.apple_asc_key_id, "typ": "JWT"},
        )

    @staticmethod
    async def _apple_get_json(
        client: httpx.AsyncClient,
        url: str,
        *,
        headers: dict[str, str],
        params: dict[str, str] | None = None,
    ) -> dict:
        response = await client.get(url, headers=headers, params=params)
        if response.status_code >= 400:
            detail = response.text
            try:
                errors = response.json().get("errors", [])
                if errors:
                    detail = errors[0].get("detail") or errors[0].get("title") or detail
            except ValueError:
                pass
            raise ValueError(
                f"App Store Connect API returned {response.status_code}: {detail}"
            )
        return response.json()

    async def _resolve_apple_report_request_id(
        self,
        client: httpx.AsyncClient,
        *,
        headers: dict[str, str],
        access_type: str,
    ) -> str:
        if access_type == "ONGOING" and self.apple_asc_report_request_id:
            await self._store_managed_secret(
                _apple_report_request_secret_key(access_type),
                self.apple_asc_report_request_id,
                f"App Store Connect {access_type} analytics report request ID.",
            )
            return self.apple_asc_report_request_id

        stored_request_id = await self._load_managed_secret(
            _apple_report_request_secret_key(access_type)
        )
        if stored_request_id:
            return stored_request_id

        payload = await self._apple_get_json(
            client,
            (
                "https://api.appstoreconnect.apple.com/v1/apps/"
                f"{self.apple_asc_app_id}/relationships/analyticsReportRequests"
            ),
            headers=headers,
        )
        request_ids = [item.get("id") for item in payload.get("data", []) if item.get("id")]
        for request_id in request_ids:
            request_payload = await self._apple_get_json(
                client,
                (
                    "https://api.appstoreconnect.apple.com/v1/"
                    f"analyticsReportRequests/{request_id}"
                ),
                headers=headers,
            )
            attributes = request_payload.get("data", {}).get("attributes", {})
            if attributes.get("accessType") == access_type:
                await self._store_managed_secret(
                    _apple_report_request_secret_key(access_type),
                    request_id,
                    f"App Store Connect {access_type} analytics report request ID.",
                )
                return request_id

        response = await client.post(
            "https://api.appstoreconnect.apple.com/v1/analyticsReportRequests",
            headers={**headers, "Content-Type": "application/json"},
            json={
                "data": {
                    "type": "analyticsReportRequests",
                    "attributes": {"accessType": access_type},
                    "relationships": {
                        "app": {
                            "data": {
                                "type": "apps",
                                "id": self.apple_asc_app_id,
                            }
                        }
                    },
                }
            },
        )
        if response.status_code >= 400:
            detail = response.text
            try:
                errors = response.json().get("errors", [])
                if errors:
                    detail = errors[0].get("detail") or errors[0].get("title") or detail
            except ValueError:
                pass
            raise ValueError(
                f"No {access_type} Analytics Report Request exists and Apple rejected "
                f"its creation ({response.status_code}): {detail}. An Admin API key is required."
            )
        request_id = response.json().get("data", {}).get("id")
        if not request_id:
            raise ValueError(
                f"Apple created the {access_type} request without returning its identifier."
            )
        await self._store_managed_secret(
            _apple_report_request_secret_key(access_type),
            request_id,
            f"App Store Connect {access_type} analytics report request ID.",
        )
        return request_id

    async def request_apple_analytics_report(self, *, access_type: str = "ONE_TIME_SNAPSHOT") -> str:
        """Ensure an App Store Connect Analytics Report Request exists."""
        if access_type not in {"ONGOING", "ONE_TIME_SNAPSHOT"}:
            raise ValueError("access_type must be ONGOING or ONE_TIME_SNAPSHOT.")

        token = self._build_apple_asc_token()
        headers = {"Authorization": f"Bearer {token}"}
        async with httpx.AsyncClient(timeout=60.0) as client:
            request_id = await self._resolve_apple_report_request_id(
                client,
                headers=headers,
                access_type=access_type,
            )
        return request_id

    async def _apple_paginated_data(
        self,
        client: httpx.AsyncClient,
        url: str,
        *,
        headers: dict[str, str],
        params: dict[str, str] | None = None,
    ) -> list[dict]:
        rows: list[dict] = []
        next_url: str | None = url
        next_params = params
        while next_url:
            payload = await self._apple_get_json(
                client,
                next_url,
                headers=headers,
                params=next_params,
            )
            rows.extend(payload.get("data", []))
            next_url = payload.get("links", {}).get("next")
            next_params = None
        return rows

    @staticmethod
    def _select_apple_install_reports(reports: list[dict]) -> dict[str, dict]:
        """Select standard reports needed for the requested date-grain metrics."""
        targets = {
            "downloads": (
                ("app downloads",),
                ("app store downloads",),
            ),
            "installs": (
                ("app store installation", "deletion"),
                ("app store installations", "deletions"),
            ),
            "sessions": ("app sessions",),
        }
        selected: dict[str, dict] = {}
        for key, required_terms in targets.items():
            candidates = []
            for report in reports:
                name = str(report.get("attributes", {}).get("name", "")).strip().lower()
                term_options = required_terms
                if key == "sessions":
                    term_options = (required_terms,)
                if any(all(term in name for term in terms) for terms in term_options):
                    candidates.append(report)
            if not candidates:
                continue
            candidates.sort(
                key=lambda item: (
                    "detailed" in str(item.get("attributes", {}).get("name", "")).lower(),
                    "standard" not in str(item.get("attributes", {}).get("name", "")).lower(),
                )
            )
            selected[key] = candidates[0]
        return selected

    @staticmethod
    def _parse_apple_report_row_date(row: dict) -> date | None:
        """Parse the event date from an App Store Connect report row."""
        raw_value = str(row.get("Date") or row.get("date") or "").strip()
        if not raw_value:
            return None
        try:
            return date.fromisoformat(raw_value[:10])
        except ValueError:
            return None

    async def fetch_apple_install_rows(
        self,
        start_date: date,
        end_date: date,
        *,
        access_type: str = "ONGOING",
    ) -> list[dict]:
        """Download latest daily Apple download/install/session report partitions."""
        if access_type not in {"ONGOING", "ONE_TIME_SNAPSHOT"}:
            raise ValueError(f"Unsupported Apple analytics access type: {access_type}")

        raw_rows: list[dict] = []
        api_start_date = max(start_date, APPLE_API_HISTORY_START_DATE)
        if api_start_date > end_date:
            return raw_rows

        token = self._build_apple_asc_token()
        headers = {"Authorization": f"Bearer {token}"}
        async with httpx.AsyncClient(timeout=60.0, follow_redirects=True) as client:
            request_id = await self._resolve_apple_report_request_id(
                client,
                headers=headers,
                access_type=access_type,
            )
            reports = await self._apple_paginated_data(
                client,
                (
                    "https://api.appstoreconnect.apple.com/v1/"
                    f"analyticsReportRequests/{request_id}/reports"
                ),
                headers=headers,
            )
            selected = self._select_apple_install_reports(reports)
            missing = [
                label for label in ("downloads", "installs", "sessions") if label not in selected
            ]
            if missing:
                raise ValueError(
                    "Required App Store Connect reports are not available yet: "
                    + ", ".join(missing)
                    + ". New report requests usually need 24-48 hours to generate."
            )

            today = datetime.now(timezone.utc).date()
            summarized_rows: dict[tuple[str, str, date, str], dict] = {}
            for report_key, report in selected.items():
                report_id = report["id"]
                report_name = report.get("attributes", {}).get("name", report_key)
                instances = await self._apple_paginated_data(
                    client,
                    (
                        "https://api.appstoreconnect.apple.com/v1/"
                        f"analyticsReports/{report_id}/instances"
                    ),
                    headers=headers,
                    params={"filter[granularity]": "DAILY"},
                )

                relevant_instances = []
                for instance in instances:
                    attributes = instance.get("attributes", {})
                    processing_date = pd_date = attributes.get("processingDate")
                    if not processing_date:
                        continue
                    try:
                        pd_date = date.fromisoformat(str(processing_date))
                    except ValueError:
                        continue
                    # Apple overwrites a Date partition with the newest processing
                    # date. Include the completeness window plus today's corrections.
                    if access_type == "ONE_TIME_SNAPSHOT":  # noqa: SIM114 - preserve existing branches
                        relevant_instances.append(instance)
                    elif api_start_date <= pd_date <= min(today, end_date + timedelta(days=5)):  # noqa: SIM114
                        relevant_instances.append(instance)
                    elif pd_date == today:
                        relevant_instances.append(instance)

                relevant_instances.sort(
                    key=lambda item: item.get("attributes", {}).get("processingDate", "")
                )
                for instance in relevant_instances:
                    processing_date = instance.get("attributes", {}).get("processingDate")
                    segments = await self._apple_paginated_data(
                        client,
                        (
                            "https://api.appstoreconnect.apple.com/v1/"
                            f"analyticsReportInstances/{instance['id']}/segments"
                        ),
                        headers=headers,
                    )
                    for segment in segments:
                        url = segment.get("attributes", {}).get("url")
                        if not url:
                            continue
                        response = await client.get(url)
                        response.raise_for_status()
                        content = gzip.decompress(response.content).decode("utf-8-sig")
                        for row in csv.DictReader(io.StringIO(content), delimiter="\t"):
                            row_date = self._parse_apple_report_row_date(row)
                            if (
                                row_date is None
                                or row_date < api_start_date
                                or row_date > end_date
                            ):
                                continue
                            if report_key == "downloads":
                                download_type = str(row.get("Download Type", "")).strip()
                                normalized_type = download_type.lower().replace("-", " ")
                                if normalized_type == "first time download":
                                    download_type = "First-time download"
                                elif normalized_type == "redownload":
                                    download_type = "Redownload"
                                else:
                                    continue
                                key = (report_key, str(processing_date), row_date, download_type)
                                target = summarized_rows.setdefault(
                                    key,
                                    {
                                        "Date": row_date.isoformat(),
                                        "Download Type": download_type,
                                        "Counts": 0,
                                        "_apple_report": report_key,
                                        "_apple_report_name": report_name,
                                        "_apple_processing_date": processing_date,
                                    },
                                )
                                target["Counts"] += self._parse_apple_backfill_count(
                                    row.get("Counts", 0)
                                )
                            elif report_key == "installs":
                                event = str(row.get("Event", "")).strip()
                                if event.lower() != "delete":
                                    continue
                                key = (report_key, str(processing_date), row_date, event.lower())
                                target = summarized_rows.setdefault(
                                    key,
                                    {
                                        "Date": row_date.isoformat(),
                                        "Event": "Delete",
                                        "Counts": 0,
                                        "_apple_report": report_key,
                                        "_apple_report_name": report_name,
                                        "_apple_processing_date": processing_date,
                                    },
                                )
                                target["Counts"] += self._parse_apple_backfill_count(
                                    row.get("Counts", 0)
                                )
                            elif report_key == "sessions":
                                key = (report_key, str(processing_date), row_date, "unique_devices")
                                target = summarized_rows.setdefault(
                                    key,
                                    {
                                        "Date": row_date.isoformat(),
                                        "Unique Devices": 0,
                                        "_apple_report": report_key,
                                        "_apple_report_name": report_name,
                                        "_apple_processing_date": processing_date,
                                    },
                                )
                                target["Unique Devices"] += self._parse_apple_backfill_count(
                                    row.get("Unique Devices", 0)
                                )
            raw_rows.extend(summarized_rows.values())
            return raw_rows

    @staticmethod
    def _parse_apple_backfill_count(raw_value) -> int:
        normalized = str(raw_value or "0").replace(",", "").strip()
        if not normalized:
            return 0
        return int(float(normalized))

