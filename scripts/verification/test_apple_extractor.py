"""Characterize Apple report extraction with synthetic responses."""

import asyncio
import gzip
from datetime import date
from types import SimpleNamespace
from unittest.mock import AsyncMock

import pytest

from app.etl.extract import ExternalApiExtractor


def test_extractor_preserves_legacy_imports():
    import csv
    import io
    import time
    from datetime import timedelta, timezone
    from zoneinfo import ZoneInfo

    from jose import jwt
    from app.etl import extract

    assert (extract.csv, extract.gzip, extract.io, extract.time) == (csv, gzip, io, time)
    assert (extract.timedelta, extract.timezone, extract.ZoneInfo, extract.jwt) == (
        timedelta, timezone, ZoneInfo, jwt,
    )


def test_select_reports_prefers_standard_and_parses_dates_counts():
    reports = [{"id": "detailed", "attributes": {"name": "App Downloads Detailed"}},
               {"id": "standard", "attributes": {"name": "App Downloads Standard"}},
               {"id": "installs", "attributes": {"name": "App Store Installations and Deletions"}},
               {"id": "sessions", "attributes": {"name": "App Sessions"}}]
    selected = ExternalApiExtractor._select_apple_install_reports(reports)
    assert {key: item["id"] for key, item in selected.items()} == {
        "downloads": "standard", "installs": "installs", "sessions": "sessions"}
    assert ExternalApiExtractor._parse_apple_report_row_date({"Date": "2026-11-01T10:00"}) == date(2026, 11, 1)
    assert ExternalApiExtractor._parse_apple_report_row_date({"Date": "invalid"}) is None
    assert ExternalApiExtractor._parse_apple_backfill_count("1,234.0") == 1234


def test_apple_report_pagination_passes_parameters_only_on_first_page():
    async def scenario():
        extractor = ExternalApiExtractor.__new__(ExternalApiExtractor)
        extractor._apple_get_json = AsyncMock(side_effect=[
            {"data": [{"id": "one"}], "links": {"next": "page2"}},
            {"data": [{"id": "two"}], "links": {}},
        ])
        rows = await extractor._apple_paginated_data(object(), "page1", headers={}, params={"limit": "2"})
        assert rows == [{"id": "one"}, {"id": "two"}]
        assert extractor._apple_get_json.await_args_list[1].kwargs["params"] is None

    asyncio.run(scenario())


def test_apple_fetch_aggregates_reports_and_filters_rows(monkeypatch):
    from app.etl import extract

    async def scenario():
        extractor = ExternalApiExtractor.__new__(ExternalApiExtractor)
        extractor._build_apple_asc_token = lambda: "synthetic"
        extractor._resolve_apple_report_request_id = AsyncMock(return_value="request")
        reports = [{"id": "downloads", "attributes": {"name": "App Downloads Standard"}},
                   {"id": "installs", "attributes": {"name": "App Store Installations and Deletions"}},
                   {"id": "sessions", "attributes": {"name": "App Sessions"}}]

        async def paginated(_client, url, **_kwargs):
            if url.endswith("/reports"):
                return reports
            if url.endswith("/instances"):
                name = url.split("/")[-2]
                return [{"id": name, "attributes": {"processingDate": "2026-11-03"}}]
            return [{"attributes": {"url": url.split("/")[-2]}}]

        extractor._apple_paginated_data = paginated
        bodies = {
            "downloads": "Date\tDownload Type\tCounts\n2026-11-01\tFirst Time Download\t2\n2026-11-01\tFirst-time download\t3\n2026-10-01\tRedownload\t9\n",
            "installs": "Date\tEvent\tCounts\n2026-11-01\tDelete\t4\n2026-11-01\tInstall\t8\n",
            "sessions": "Date\tUnique Devices\n2026-11-01\t12\n",
        }

        class FakeClient:
            def __init__(self, **kwargs):
                pass

            async def __aenter__(self):
                return self

            async def __aexit__(self, *args):
                return None

            async def get(self, url):
                return SimpleNamespace(content=gzip.compress(bodies[url].encode()), raise_for_status=lambda: None)

        monkeypatch.setattr(extract.httpx, "AsyncClient", FakeClient)
        rows = await extractor.fetch_apple_install_rows(date(2026, 11, 1), date(2026, 11, 1),
                                                        access_type="ONE_TIME_SNAPSHOT")
        by_report = {row["_apple_report"]: row for row in rows}
        assert by_report["downloads"]["Counts"] == 5
        assert by_report["installs"]["Counts"] == 4
        assert by_report["sessions"]["Unique Devices"] == 12
        assert all(row["_apple_processing_date"] == "2026-11-03" for row in rows)
        with pytest.raises(ValueError, match="Unsupported Apple analytics access type"):
            await extractor.fetch_apple_install_rows(date(2026, 1, 1), date(2026, 1, 2), access_type="BAD")

    asyncio.run(scenario())
