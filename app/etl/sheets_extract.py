"""Google Sheets extraction methods."""

from __future__ import annotations

import asyncio

class SheetsExtractorMixin:
    """Source-specific methods for the existing extractor facade."""

    async def fetch_sheet_values(self, range_name: str) -> list:
        """Fetch raw row values from one Google Sheets range.

        Args:
            range_name (str): A1 notation sheet range (for example
                ``'Google Ads Campaign'!A:I``).

        Returns:
            list: Raw values payload as list of rows, where the first row is
            expected to be the header.

        Raises:
            googleapiclient.errors.HttpError: Raised when Sheets API request fails.
        """

        if self.service is None or not self.sheet_id:
            raise ValueError(
                "Google Sheets credentials are not fully configured. "
                "Required env vars: GSHEET_SA_CREDS and GSHEET_SHEET_ID."
            )

        def _request():
            result = self.service.spreadsheets().values().get(
                spreadsheetId=self.sheet_id,
                range=range_name,
            ).execute()
            return result.get("values", [])

        return await asyncio.to_thread(_request)

    async def fetch_first_deposit_records(self) -> list[dict]:
        """Fetch raw first-deposit rows from the configured Google Sheet."""
        return await self._fetch_first_deposit_sheet_records(self.first_deposit_sheet_range)

    async def fetch_app_first_deposit_records(self) -> list[dict]:
        """Read app deposits from the shared Summary Ads spreadsheet."""
        if not self.app_first_deposit_sheet_range:
            raise ValueError("APP_FIRST_DEPOSIT_GSHEET_RANGE is required")
        return await self._fetch_first_deposit_sheet_records(self.app_first_deposit_sheet_range)

    async def _fetch_first_deposit_sheet_records(self, sheet_range: str) -> list[dict]:
        """Read shared deposit fields, excluding tracker tokens."""
        if self.service is None or not self.first_deposit_sheet_id:
            raise ValueError(
                "First deposit Google Sheet credentials are not fully configured. "
                "Required env vars: GSHEET_SA_CREDS and FIRST_DEPOSIT_SHEET_ID."
            )

        def _request():
            result = self.service.spreadsheets().values().get(
                spreadsheetId=self.first_deposit_sheet_id,
                range=sheet_range,
            ).execute()
            return result.get("values", [])

        values = await asyncio.to_thread(_request)
        if not values:
            return []

        headers = [str(header).strip() for header in values[0]]
        source_columns = {
            "id",
            "email",
            "phone",
            "fullname",
            "tgl_regis",
            "tag",
            "campaignid",
            "campaign_id",
            "source_name",
            "protection",
            "Status\nNew / Existing",
            "Assign Date",
            "Analyst",
            "First Depo Date",
            "First Depo $",
            "Time To Closing",
            "NMI",
            "Lot",
            "Cabang",
            "Pool",
        }
        required = {"id", "email", "tgl_regis", "Status\nNew / Existing", "First Depo $"}
        required.add("source_name" if sheet_range == self.app_first_deposit_sheet_range else "tag")
        required.add("campaign_id" if sheet_range == self.app_first_deposit_sheet_range else "campaignid")
        missing = required.difference(headers)
        if missing:
            raise ValueError(f"Missing first deposit sheet columns: {sorted(missing)}")
        records: list[dict] = []
        for row in values[1:]:
            padded_row = list(row) + [""] * (len(headers) - len(row))
            record = {
                header: padded_row[index]
                for index, header in enumerate(headers)
                if header in source_columns
            }
            if any(str(value).strip() for value in record.values()):
                records.append(record)

        return records

    async def fetch_ms_deposit_records(self) -> list[dict]:
        """Fetch raw MS1 deposit/activity rows from the configured Google Sheet."""
        if self.service is None or not self.first_deposit_sheet_id:
            raise ValueError(
                "MS deposit Google Sheet credentials are not fully configured. "
                "Required env vars: GSHEET_SA_CREDS and FIRST_DEPOSIT_SHEET_ID."
            )

        def _request():
            result = self.service.spreadsheets().values().get(
                spreadsheetId=self.first_deposit_sheet_id,
                range=self.ms_deposit_sheet_range,
            ).execute()
            return result.get("values", [])

        values = await asyncio.to_thread(_request)
        if not values:
            return []

        headers = [str(header).strip() for header in values[0]]
        source_columns = {
            "email",
            "tag",
            "campaignid",
            "Status\nNew / Existing",
            "First Depo $",
            "Time To Closing",
            "Last Depo",
            "Last Depo Amount",
            "Last Activity",
        }
        records: list[dict] = []
        for row in values[1:]:
            padded_row = list(row) + [""] * (len(headers) - len(row))
            record = {
                header: padded_row[index]
                for index, header in enumerate(headers)
                if header in source_columns
            }
            if any(str(value).strip() for value in record.values()):
                records.append(record)

        return records

    async def fetch_daily_register_rows(self) -> list:
        """Fetch raw daily registration rows from the configured Google Sheet."""
        if self.service is None or not self.daily_regis_sheet_id:
            raise ValueError(
                "Daily register Google Sheet credentials are not fully configured. "
                "Required env vars: GSHEET_SA_CREDS and DAILY_REGIS_SHEET_ID."
            )

        def _request():
            result = self.service.spreadsheets().values().get(
                spreadsheetId=self.daily_regis_sheet_id,
                range=self.daily_regis_sheet_range,
            ).execute()
            return result.get("values", [])

        return await asyncio.to_thread(_request)

    async def fetch_regis_utm_daily_rows(self) -> list:
        """Fetch date, source, and value rows from the configured All Regis sheet."""
        if self.service is None or not self.regis_utm_gsheet_sheet_id:
            raise ValueError(
                "Regis UTM Google Sheet credentials are not fully configured. "
                "Required env vars: GSHEET_SA_CREDS and REGIS_UTM_GHSEET_SHEET_ID."
            )

        def _request():
            result = self.service.spreadsheets().values().get(
                spreadsheetId=self.regis_utm_gsheet_sheet_id,
                range=self.regis_utm_sheet_range,
            ).execute()
            return result.get("values", [])

        return await asyncio.to_thread(_request)

    async def fetch_tools_fixed_cost_rows(self) -> list:
        """Read numeric allocations and serial-date headers from Summary - Cost."""
        if self.service is None or not self.overview_sheet_id or not self.summary_cost_sheet_range:
            raise ValueError("Tools Fixed Cost requires GSHEET_SA_CREDS, OVERVIEW_GSHEET_ID and SUMMARY_COST_GHSHEET_RANGE.")

        def request():
            return self.service.spreadsheets().values().get(
                spreadsheetId=self.overview_sheet_id,
                range=self.summary_cost_sheet_range,
                valueRenderOption="UNFORMATTED_VALUE",
                dateTimeRenderOption="SERIAL_NUMBER",
            ).execute().get("values", [])

        return await asyncio.to_thread(request)

    async def fetch_all_depo_rows(self) -> list:
        """Read daily aggregates using the shared Sheets service account."""
        if self.service is None or not self.overview_sheet_id or not self.all_depo_sheet_range:
            raise ValueError("All Depo requires GSHEET_SA_CREDS, OVERVIEW_GSHEET_ID and ALL_DEPO_GSHEET_RANGE.")

        def request():
            return self.service.spreadsheets().values().get(
                spreadsheetId=self.overview_sheet_id,
                range=self.all_depo_sheet_range,
                valueRenderOption="UNFORMATTED_VALUE",
                dateTimeRenderOption="FORMATTED_STRING",
            ).execute().get("values", [])

        return await asyncio.to_thread(request)

    async def fetch_first_depo_rows(self) -> list:
        """Read daily aggregates using the shared Sheets service account."""
        if self.service is None or not self.overview_sheet_id or not self.first_depo_sheet_range:
            raise ValueError("First Depo requires GSHEET_SA_CREDS, OVERVIEW_GSHEET_ID and FIRST_DEPO_GSHEET_RANGE.")

        def request():
            return self.service.spreadsheets().values().get(
                spreadsheetId=self.overview_sheet_id,
                range=self.first_depo_sheet_range,
                valueRenderOption="UNFORMATTED_VALUE",
                dateTimeRenderOption="FORMATTED_STRING",
            ).execute().get("values", [])

        return await asyncio.to_thread(request)

    async def fetch_all_subscription_rows(self) -> list:
        """Read daily aggregates using the shared Sheets service account."""
        if self.service is None or not self.overview_sheet_id or not self.all_subscription_sheet_range:
            raise ValueError("All Subscription requires GSHEET_SA_CREDS, OVERVIEW_GSHEET_ID and ALL_SUBS_GSHEET_RANGE.")

        def request():
            return self.service.spreadsheets().values().get(
                spreadsheetId=self.overview_sheet_id,
                range=self.all_subscription_sheet_range,
                valueRenderOption="UNFORMATTED_VALUE",
                dateTimeRenderOption="FORMATTED_STRING",
            ).execute().get("values", [])

        return await asyncio.to_thread(request)

    async def fetch_first_subs_rows(self) -> list:
        """Read daily aggregates using the shared Sheets service account."""
        if self.service is None or not self.overview_sheet_id or not self.first_subs_sheet_range:
            raise ValueError("First Subs requires GSHEET_SA_CREDS, OVERVIEW_GSHEET_ID and FIRST_SUBS_GSHEET_RANGE.")

        def request():
            return self.service.spreadsheets().values().get(
                spreadsheetId=self.overview_sheet_id,
                range=self.first_subs_sheet_range,
                valueRenderOption="UNFORMATTED_VALUE",
                dateTimeRenderOption="FORMATTED_STRING",
            ).execute().get("values", [])

        return await asyncio.to_thread(request)

    async def fetch_data_socmed_rows(self) -> list[dict]:
        """Read only the requested registration fields, including in raw staging."""
        from app.etl.transform import project_data_socmed_rows

        if self.service is None or not self.data_socmed_sheet_id or not self.data_socmed_sheet_range:
            raise ValueError(
                "Data Socmed requires GSHEET_SA_CREDS, DATA_SOCMED_GSHEET and DATA_SOCMED_GSHEET_RANGE."
            )

        def request():
            return self.service.spreadsheets().values().get(
                spreadsheetId=self.data_socmed_sheet_id,
                range=self.data_socmed_sheet_range,
                valueRenderOption="UNFORMATTED_VALUE",
                dateTimeRenderOption="FORMATTED_STRING",
            ).execute().get("values", [])

        return project_data_socmed_rows(await asyncio.to_thread(request))

    async def fetch_ois_rows(self) -> list[dict]:
        """Read configured OIS values with the shared read-only GSheet credentials."""
        from app.etl.ois.transform import project_rows
        if self.service is None or not self.ois_sheet_id or not self.ois_sheet_range:
            raise ValueError("OIS requires GSHEET_SA_CREDS, OIS_GSHEET_ID and OIS_GSHEET_RANGE.")

        def request():
            return self.service.spreadsheets().values().get(
                spreadsheetId=self.ois_sheet_id, range=self.ois_sheet_range,
                valueRenderOption="UNFORMATTED_VALUE", dateTimeRenderOption="FORMATTED_STRING",
            ).execute(num_retries=3).get("values", [])

        return project_rows(await asyncio.to_thread(request))
