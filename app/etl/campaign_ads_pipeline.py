"""Orchestrate campaign ads ETL pipelines."""

from sqlalchemy.ext.asyncio import AsyncSession

from app.etl.load import delete_rows_in_date_window, upsert_ads_rows
from app.etl.pipeline_core import DateWindowPipelineSpec
from app.etl.quality import validate_ads_dataframe
from app.etl.staging import stage_ads_raw


class CampaignAdsPipelineMixin:
    """Campaign ads ETL method for the shared pipeline service."""

    async def campaign_ads(
        self,
        range_name: str,
        session: AsyncSession,
        classes: type,
        start_date=None,
        end_date=None,
        types: str = "auto",
        run_id: str | None = None,
    ) -> str:
        """Run ads ETL flow for one Sheets range and target ads table.

        Args:
            range_name (str): Google Sheets range in A1 notation.
            session (AsyncSession): Active database session.
            classes (type): Target ads model class (`GoogleAds`, `FacebookAds`, `TikTokAds`).
            start_date: Requested start date (used in manual mode).
            end_date: Requested end date (used in manual mode).
            types (str): Update mode (`auto` or `manual`).
            run_id (str | None): ETL run identifier for traceability.

        Returns:
            str: User-facing status message describing ETL outcome.

        Raises:
            fastapi.HTTPException: Raised when extraction, validation, or load fails.
        """
        source_name = classes.__tablename__
        api_range_name_map = {
            "google_ads": "google_ads_api",
            "facebook_ads": "meta_ads_api",
        }

        async def extract(target_start, target_end):
            if source_name == "google_ads":
                return await self._fetch_google_ads_metrics(start_date=target_start, end_date=target_end)
            if source_name == "facebook_ads":
                return await self._fetch_facebook_ads_metrics(start_date=target_start, end_date=target_end)
            return await self._fetch_sheet_values(range_name)

        async def stage(session_: AsyncSession, raw_rows: list, run_id_: str | None) -> int:
            return await stage_ads_raw(
                session=session_,
                raw_rows=raw_rows,
                run_id=run_id_,
                source=source_name,
                range_name=api_range_name_map.get(source_name, range_name),
            )

        async def delete_window(session_: AsyncSession, target_start, target_end) -> int:
            return await delete_rows_in_date_window(
                session=session_,
                model_cls=classes,
                window_start=target_start,
                window_end=target_end,
            )

        async def load_rows(session_: AsyncSession, rows: list[dict]) -> None:
            await upsert_ads_rows(session=session_, model_cls=classes, rows=rows)

        spec = DateWindowPipelineSpec(
            label="campaign_ads",
            source=source_name,
            empty_metric_name="Ads source",
            date_column="date",
            auto_skip_model=classes,
            extract=extract,
            stage=stage,
            parse=self._parse_ads_dataframe,
            validate=validate_ads_dataframe,
            build_rows=lambda df, pull_date: self._build_ads_models(
                df=df,
                model_cls=classes,
                pull_date=pull_date,
            ),
            delete_window=delete_window,
            load_rows=load_rows,
        )
        return await self._run_date_window_pipeline(
            spec=spec,
            session=session,
            start_date=start_date,
            end_date=end_date,
            types=types,
            run_id=run_id,
        )

