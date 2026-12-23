"""Characterize Sheets, GA4 and ads extractors with synthetic providers."""

import asyncio
from datetime import date
from types import SimpleNamespace
from unittest.mock import AsyncMock

import pytest

from app.etl import extract


DAY = date(2026, 11, 1)


class SheetService:
    def __init__(self, values):
        self.values_data = values
        self.calls = []

    def spreadsheets(self):
        return self

    def values(self):
        return self

    def get(self, **kwargs):
        self.calls.append(kwargs)
        return self

    def execute(self, **kwargs):
        self.calls.append({"execute": kwargs})
        return {"values": self.values_data}


def extractor():
    item = extract.ExternalApiExtractor.__new__(extract.ExternalApiExtractor)
    item.service = SheetService([])
    item.sheet_id = "synthetic-sheet"
    item.first_deposit_sheet_id = "deposit-sheet"
    item.first_deposit_sheet_range = "deposit-range"
    item.app_first_deposit_sheet_range = "app-range"
    item.ms_deposit_sheet_range = "ms-range"
    item.daily_regis_sheet_id = "register-sheet"
    item.daily_regis_sheet_range = "register-range"
    item.regis_utm_gsheet_sheet_id = "utm-sheet"
    item.regis_utm_sheet_range = "utm-range"
    item.overview_sheet_id = "overview-sheet"
    item.summary_cost_sheet_range = "cost-range"
    item.all_depo_sheet_range = "all-depo-range"
    item.first_depo_sheet_range = "first-depo-range"
    item.all_subscription_sheet_range = "all-subs-range"
    item.first_subs_sheet_range = "first-subs-range"
    item.data_socmed_sheet_id = "socmed-sheet"
    item.data_socmed_sheet_range = "socmed-range"
    item.ois_sheet_id = "ois-sheet"
    item.ois_sheet_range = "ois-range"
    return item


@pytest.mark.parametrize("method,spreadsheet,range_name,options", [
    ("fetch_daily_register_rows", "register-sheet", "register-range", {}),
    ("fetch_regis_utm_daily_rows", "utm-sheet", "utm-range", {}),
    ("fetch_tools_fixed_cost_rows", "overview-sheet", "cost-range", {"valueRenderOption": "UNFORMATTED_VALUE", "dateTimeRenderOption": "SERIAL_NUMBER"}),
    ("fetch_all_depo_rows", "overview-sheet", "all-depo-range", {"valueRenderOption": "UNFORMATTED_VALUE", "dateTimeRenderOption": "FORMATTED_STRING"}),
    ("fetch_first_depo_rows", "overview-sheet", "first-depo-range", {"valueRenderOption": "UNFORMATTED_VALUE", "dateTimeRenderOption": "FORMATTED_STRING"}),
    ("fetch_all_subscription_rows", "overview-sheet", "all-subs-range", {"valueRenderOption": "UNFORMATTED_VALUE", "dateTimeRenderOption": "FORMATTED_STRING"}),
    ("fetch_first_subs_rows", "overview-sheet", "first-subs-range", {"valueRenderOption": "UNFORMATTED_VALUE", "dateTimeRenderOption": "FORMATTED_STRING"}),
])
def test_sheet_requests_and_empty_results(method, spreadsheet, range_name, options):
    item = extractor()
    assert asyncio.run(getattr(item, method)()) == []
    assert item.service.calls == [{"spreadsheetId": spreadsheet, "range": range_name, **options}, {"execute": {}}]


def test_sheet_deposit_parsing_and_validation():
    item = extractor()
    item.service.values_data = [["id", "email", "tgl_regis", "tag", "campaignid", "Status\nNew / Existing", "First Depo $", "tracker"],
                                ["1", "synthetic@example.invalid", "2026-11-01", "web", "c1", "New", "5", "ignored"], []]
    result = asyncio.run(item.fetch_first_deposit_records())
    assert result == [{"id": "1", "email": "synthetic@example.invalid", "tgl_regis": "2026-11-01", "tag": "web", "campaignid": "c1", "Status\nNew / Existing": "New", "First Depo $": "5"}]
    assert item.service.calls[0] == {"spreadsheetId": "deposit-sheet", "range": "deposit-range"}
    item.service.values_data = [["id"]]
    with pytest.raises(ValueError, match="Missing first deposit sheet columns"):
        asyncio.run(item.fetch_app_first_deposit_records())
    item.service = None
    with pytest.raises(ValueError, match="Google Sheets credentials"):
        asyncio.run(item.fetch_sheet_values("range"))


def test_sheet_app_and_ms_deposit_parsing():
    item = extractor()
    item.service.values_data = [["id", "email", "tgl_regis", "source_name", "campaign_id", "Status\nNew / Existing", "First Depo $"],
                                ["1", "example@example.invalid", "2026-11-01", "google", "c1", "New", "5"]]
    assert asyncio.run(item.fetch_app_first_deposit_records())[0]["source_name"] == "google"
    assert item.service.calls[0]["range"] == "app-range"
    item.service.calls.clear()
    item.service.values_data = [["email", "tag", "campaignid", "Last Activity", "irrelevant"],
                                ["example@example.invalid", "web", "c1", "2026-11-01", "ignored"]]
    assert asyncio.run(item.fetch_ms_deposit_records()) == [{"email": "example@example.invalid", "tag": "web", "campaignid": "c1", "Last Activity": "2026-11-01"}]
    assert item.service.calls[0]["range"] == "ms-range"


def test_sheet_provider_error_propagates():
    item = extractor()
    def fail(**kwargs):
        raise RuntimeError("synthetic sheet failure")
    item.service.execute = fail
    with pytest.raises(RuntimeError, match="synthetic sheet failure"):
        asyncio.run(item.fetch_sheet_values("A1:B2"))


def test_sheet_standard_ois_and_socmed_request_options():
    item = extractor()
    assert asyncio.run(item.fetch_sheet_values("A1:B2")) == []
    assert item.service.calls == [{"spreadsheetId": "synthetic-sheet", "range": "A1:B2"}, {"execute": {}}]
    item.service.calls.clear()
    with pytest.raises(ValueError, match="OIS sheet is missing its header row"):
        asyncio.run(item.fetch_ois_rows())
    assert item.service.calls[-1] == {"execute": {"num_retries": 3}}
    item.service.calls.clear()
    assert asyncio.run(item.fetch_data_socmed_rows()) == []
    assert item.service.calls[0]["range"] == "socmed-range"


def test_ga4_request_parsing_and_configuration():
    class Ga4:
        def properties(self): return self
        def runReport(self, **kwargs): self.kwargs = kwargs; return self
        def execute(self):
            return {"rows": [{"dimensionValues": [{"value": "20261101"}, {"value": "WEB"}],
                              "metricValues": [{"value": "3"}, {"value": "7"}, {"value": "5"}]}]}
    item = extractor()
    item.ga4_service, item.ga4_property_id = Ga4(), "123"
    assert asyncio.run(item.fetch_ga4_daily_metrics(DAY, DAY)) == [{"date": "20261101", "platform": "WEB", "daily_active_users": "3", "monthly_active_users": "7", "active_users": "5"}]
    assert item.ga4_service.kwargs["property"] == "properties/123"
    assert item.ga4_service.kwargs["body"]["dateRanges"] == [{"startDate": "2026-11-01", "endDate": "2026-11-01"}]
    item.ga4_service = None
    with pytest.raises(ValueError, match="GA4 credentials"):
        asyncio.run(item.fetch_ga4_daily_metrics(DAY, DAY))


def test_google_ads_standard_and_pmax_streams():
    row = SimpleNamespace(segments=SimpleNamespace(date="2026-11-01"), campaign=SimpleNamespace(id=10, name="Campaign"),
                          ad_group=SimpleNamespace(name="Group"), ad_group_ad=SimpleNamespace(ad=SimpleNamespace(id=20)),
                          metrics=SimpleNamespace(cost_micros=2500000, impressions=8, clicks=3, conversions=1.6))
    class Ads:
        def __init__(self): self.calls = []
        def get_service(self, name): assert name == "GoogleAdsService"; return self
        def search_stream(self, **kwargs): self.calls.append(kwargs); return [SimpleNamespace(results=[row])]
    item = extractor()
    item.google_ads_client, item.google_ads_customer_id = Ads(), "123"
    rows = asyncio.run(item.fetch_google_ads_metrics(DAY, DAY))
    assert [(r["ad_group"], r["cost"], r["leads"]) for r in rows] == [("Group", 2.5, 2), ("pmax", 2.5, 2)]
    assert len(item.google_ads_client.calls) == 2
    assert all(call["customer_id"] == "123" and "2026-11-01" in call["query"] for call in item.google_ads_client.calls)


def test_google_ads_missing_configuration():
    item = extractor()
    item.google_ads_client, item.google_ads_customer_id = None, ""
    item._build_google_ads_client = AsyncMock(return_value=None)
    with pytest.raises(ValueError, match="Google Ads credentials"):
        asyncio.run(item.fetch_google_ads_metrics(DAY, DAY))
    item._build_google_ads_client.assert_awaited_once()


def test_google_ads_empty_streams():
    class Ads:
        def get_service(self, name): return self
        def search_stream(self, **kwargs): return []
    item = extractor()
    item.google_ads_client, item.google_ads_customer_id = Ads(), "123"
    assert asyncio.run(item.fetch_google_ads_metrics(DAY, DAY)) == []


def test_meta_ads_pagination_and_legacy_http_patch(monkeypatch):
    calls = []
    class Response:
        def __init__(self, payload): self.payload = payload
        def raise_for_status(self): pass
        def json(self): return self.payload
    class Client:
        def __init__(self, timeout): assert timeout == 120
        async def __aenter__(self): return self
        async def __aexit__(self, *args): pass
        async def get(self, url, params=None):
            calls.append((url, params))
            if len(calls) == 1:
                return Response({"data": [{"date_start": "2026-11-01", "campaign_id": "1", "spend": "2.5", "impressions": "8", "clicks": "3"}],
                                 "paging": {"next": "https://example.invalid/next"}})
            return Response({"data": []})
    monkeypatch.setattr(extract.httpx, "AsyncClient", Client)
    item = extractor()
    item.meta_ad_id, item.meta_api_version = "123", "v24.0"
    item._load_managed_secret = AsyncMock(return_value="synthetic-token")
    rows = asyncio.run(item.fetch_facebook_ads_metrics(DAY, DAY))
    assert len(rows) == 1 and rows[0]["cost"] == 2.5 and rows[0]["impressions"] == 8
    assert calls[0][0].endswith("/act_123/insights") and calls[0][1]["limit"] == 500
    assert calls[1] == ("https://example.invalid/next", None)


def test_meta_ads_fallback_uses_legacy_config_patch(monkeypatch):
    calls = []
    class Response:
        def raise_for_status(self): pass
        def json(self): return {"data": []}
    class Client:
        def __init__(self, timeout): pass
        async def __aenter__(self): return self
        async def __aexit__(self, *args): pass
        async def get(self, url, params=None): calls.append(params); return Response()
    monkeypatch.setattr(extract.httpx, "AsyncClient", Client)
    monkeypatch.setattr(extract, "config", lambda name, default=None, cast=None: "fallback-token")
    item = extractor()
    item.meta_ad_id, item.meta_api_version = "123", "v24.0"
    item._load_managed_secret = AsyncMock(return_value="")
    assert asyncio.run(item.fetch_facebook_ads_metrics(DAY, DAY)) == []
    assert calls[0]["access_token"] == "fallback-token"


def test_meta_ads_provider_error_propagates(monkeypatch):
    class Response:
        def raise_for_status(self): raise RuntimeError("synthetic Meta failure")
    class Client:
        def __init__(self, timeout): pass
        async def __aenter__(self): return self
        async def __aexit__(self, *args): pass
        async def get(self, url, params=None): return Response()
    monkeypatch.setattr(extract.httpx, "AsyncClient", Client)
    item = extractor()
    item.meta_ad_id, item.meta_api_version = "123", "v24.0"
    item._load_managed_secret = AsyncMock(return_value="synthetic-token")
    with pytest.raises(RuntimeError, match="synthetic Meta failure"):
        asyncio.run(item.fetch_facebook_ads_metrics(DAY, DAY))


def test_facade_initializes_without_credentials(monkeypatch):
    monkeypatch.setattr(extract, "config", lambda name, default=None, cast=None: default)
    item = extract.ExternalApiExtractor()
    assert item.service is None and item.ga4_service is None and item.google_ads_client is None
