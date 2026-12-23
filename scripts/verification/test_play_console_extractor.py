"""Characterize Play Console extraction without provider calls."""

import asyncio
import gzip
from datetime import date
from types import SimpleNamespace
from unittest.mock import Mock

import pytest

from app.etl.extract import ExternalApiExtractor


def test_play_console_filters_months_and_preserves_source_object():
    extractor = ExternalApiExtractor.__new__(ExternalApiExtractor)
    extractor._list_play_console_report_objects = lambda: [
        "stats/installs/202611_app_overview.csv",
        "stats/installs/202610_app_overview.csv",
        "stats/installs/202611_app_detail.csv",
        "other/202611_app_overview.csv",
    ]
    extractor._download_play_console_csv = lambda name: [{"value": "3"}]
    rows = extractor._fetch_play_console_install_rows_sync(date(2026, 11, 1), date(2026, 11, 30))
    assert rows == [{"value": "3", "source_object": "stats/installs/202611_app_overview.csv"}]


def test_play_console_lists_paginated_matching_objects():
    extractor = ExternalApiExtractor.__new__(ExternalApiExtractor)
    extractor.play_console_report_prefixes = ["stats/installs"]
    extractor.play_console_report_bucket = "synthetic-bucket"
    extractor.play_console_package_name = "example.app"
    pages = [
        {"items": [{"name": "stats/installs/example.app.csv"}, {"name": "other.csv"}],
         "nextPageToken": "next"},
        {"items": [{"name": "stats/installs/example.app.csv"},
                   {"name": "stats/installs/example.app.csv.gz"}, {"name": "example.app.txt"}]},
    ]
    list_request = Mock(side_effect=[SimpleNamespace(execute=lambda page=page: page) for page in pages])
    extractor.play_console_storage_service = SimpleNamespace(objects=lambda: SimpleNamespace(list=list_request))
    assert extractor._list_play_console_report_objects() == [
        "stats/installs/example.app.csv", "stats/installs/example.app.csv.gz"]
    assert list_request.call_args_list[1].kwargs["pageToken"] == "next"


def test_play_console_checks_required_configuration_before_access():
    extractor = ExternalApiExtractor.__new__(ExternalApiExtractor)
    extractor.play_console_storage_service = None
    with pytest.raises(ValueError, match="credentials are not configured"):
        asyncio.run(extractor.fetch_play_console_install_rows(date(2026, 1, 1), date(2026, 1, 2)))


def test_play_console_download_decodes_gzip_csv(monkeypatch):
    from app.etl import play_console_extract

    extractor = ExternalApiExtractor.__new__(ExternalApiExtractor)
    extractor.play_console_report_bucket = "synthetic-bucket"
    extractor.play_console_storage_service = SimpleNamespace(
        objects=lambda: SimpleNamespace(get_media=lambda **kwargs: object()))

    class FakeDownloader:
        def __init__(self, buffer, request):
            self.buffer = buffer

        def next_chunk(self):
            self.buffer.write(gzip.compress("Date,Installs\n2026-11-01,3\n".encode()))
            return None, True

    monkeypatch.setattr(play_console_extract, "MediaIoBaseDownload", FakeDownloader)
    assert extractor._download_play_console_csv("synthetic.csv.gz") == [
        {"Date": "2026-11-01", "Installs": "3"}]
