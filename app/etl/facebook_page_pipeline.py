"""Orchestrate Facebook Page account and media ETL pipelines."""

from sqlalchemy.ext.asyncio import AsyncSession

from app.db.models.external_api import FacebookPageInsights, FacebookPageMediaInsights
from app.etl.load import (delete_rows_in_date_window, upsert_facebook_page_insights_rows,
                          upsert_facebook_page_media_insights_rows)
from app.etl.pipeline_core import DateWindowPipelineSpec
from app.etl.quality import validate_facebook_page_insights_dataframe, validate_facebook_page_media_insights_dataframe
from app.etl.staging import stage_facebook_page_insights_raw, stage_facebook_page_media_insights_raw


class FacebookPagePipelineMixin:
    """Facebook Page ETL methods for the shared pipeline service."""

    async def facebook_page_insights(
        self,
        session: AsyncSession,
        start_date=None,
        end_date=None,
        types: str = "auto",
        run_id: str | None = None,
    ) -> str:
        """Run Facebook Page daily Insights ETL into ``facebook_page_insights``."""
        async def extract(target_start, target_end):
            return await self._fetch_facebook_page_insights(start_date=target_start, end_date=target_end)

        async def stage(session_: AsyncSession, raw_rows: list, run_id_: str | None) -> int:
            return await stage_facebook_page_insights_raw(
                session=session_,
                raw_rows=raw_rows,
                run_id=run_id_,
                source="facebook_page_insights",
            )

        async def delete_window(session_: AsyncSession, target_start, target_end) -> int:
            return await delete_rows_in_date_window(
                session=session_,
                model_cls=FacebookPageInsights,
                window_start=target_start,
                window_end=target_end,
            )

        spec = DateWindowPipelineSpec(
            label="facebook_page_insights",
            source="facebook_page_insights",
            empty_metric_name="Facebook Page insights",
            date_column="date",
            auto_skip_model=FacebookPageInsights,
            extract=extract,
            stage=stage,
            parse=self._parse_facebook_page_insights_dataframe,
            validate=validate_facebook_page_insights_dataframe,
            build_rows=self._build_facebook_page_insights_models,
            delete_window=delete_window,
            load_rows=upsert_facebook_page_insights_rows,
        )
        return await self._run_date_window_pipeline(
            spec=spec,
            session=session,
            start_date=start_date,
            end_date=end_date,
            types=types,
            run_id=run_id,
        )

    async def facebook_page_media_insights(
        self,
        session: AsyncSession,
        start_date=None,
        end_date=None,
        types: str = "auto",
        run_id: str | None = None,
    ) -> str:
        """Run Facebook Page post/media Insights ETL into ``facebook_page_media_insights``."""
        async def extract(target_start, target_end):
            return await self._fetch_facebook_page_media_insights(start_date=target_start, end_date=target_end)

        async def stage(session_: AsyncSession, raw_rows: list, run_id_: str | None) -> int:
            return await stage_facebook_page_media_insights_raw(
                session=session_,
                raw_rows=raw_rows,
                run_id=run_id_,
                source="facebook_page_media_insights",
            )

        async def delete_window(session_: AsyncSession, target_start, target_end) -> int:
            return await delete_rows_in_date_window(
                session=session_,
                model_cls=FacebookPageMediaInsights,
                window_start=target_start,
                window_end=target_end,
            )

        spec = DateWindowPipelineSpec(
            label="facebook_page_media_insights",
            source="facebook_page_media_insights",
            empty_metric_name="Facebook Page media insights",
            date_column="date",
            auto_skip_model=FacebookPageMediaInsights,
            extract=extract,
            stage=stage,
            parse=self._parse_facebook_page_media_insights_dataframe,
            validate=validate_facebook_page_media_insights_dataframe,
            build_rows=self._build_facebook_page_media_insights_models,
            delete_window=delete_window,
            load_rows=upsert_facebook_page_media_insights_rows,
        )
        return await self._run_date_window_pipeline(
            spec=spec,
            session=session,
            start_date=start_date,
            end_date=end_date,
            types=types,
            run_id=run_id,
        )

