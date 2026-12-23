"""Orchestrate GA4 daily metrics ETL."""

from sqlalchemy.ext.asyncio import AsyncSession

from app.db.models.external_api import Ga4DailyMetrics
from app.etl.load import delete_rows_in_date_window, upsert_ga4_rows
from app.etl.pipeline_core import DateWindowPipelineSpec
from app.etl.quality import validate_ga4_dataframe
from app.etl.staging import stage_ga4_raw


class Ga4DailyPipelineMixin:
    """GA4 daily ETL method for the shared pipeline service."""

    async def ga4_daily_metrics(
        self,
        session: AsyncSession,
        start_date=None,
        end_date=None,
        types: str = "auto",
        run_id: str | None = None,
    ) -> str:
        """Run GA4 ETL flow and persist into ``ga4_daily_metrics``.

        Args:
            session (AsyncSession): Active database session.
            start_date: Requested start date (used in manual mode).
            end_date: Requested end date (used in manual mode).
            types (str): Update mode (`auto` or `manual`).
            run_id (str | None): ETL run identifier for traceability.

        Returns:
            str: User-facing status message describing ETL outcome.

        Raises:
            fastapi.HTTPException: Raised when extraction, validation, or load fails.
        """
        async def extract(target_start, target_end):
            return await self._fetch_ga4_daily_metrics(start_date=target_start, end_date=target_end)

        async def stage(session_: AsyncSession, raw_rows: list, run_id_: str | None) -> int:
            return await stage_ga4_raw(
                session=session_,
                raw_rows=raw_rows,
                run_id=run_id_,
                source="ga4_daily_metrics",
            )

        async def delete_window(session_: AsyncSession, target_start, target_end) -> int:
            return await delete_rows_in_date_window(
                session=session_,
                model_cls=Ga4DailyMetrics,
                window_start=target_start,
                window_end=target_end,
            )

        spec = DateWindowPipelineSpec(
            label="ga4",
            source="ga4_daily_metrics",
            empty_metric_name="GA4",
            date_column="date",
            auto_skip_model=Ga4DailyMetrics,
            extract=extract,
            stage=stage,
            parse=self._parse_ga4_dataframe,
            validate=validate_ga4_dataframe,
            build_rows=self._build_ga4_models,
            delete_window=delete_window,
            load_rows=upsert_ga4_rows,
        )
        return await self._run_date_window_pipeline(
            spec=spec,
            session=session,
            start_date=start_date,
            end_date=end_date,
            types=types,
            run_id=run_id,
        )

