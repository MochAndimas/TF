"""Orchestrate YouTube daily and media ETL pipelines."""

from sqlalchemy.ext.asyncio import AsyncSession

from app.db.models.external_api import YouTubeDailyInsight, YouTubeMediaInsight
from app.etl.load import (delete_rows_in_date_window, upsert_youtube_daily_insight_rows,
                          upsert_youtube_media_insight_rows)
from app.etl.pipeline_core import DateWindowPipelineSpec
from app.etl.quality import validate_youtube_daily_insight_dataframe, validate_youtube_media_insight_dataframe
from app.etl.staging import stage_youtube_daily_insight_raw, stage_youtube_media_insight_raw


class YouTubePipelineMixin:
    """YouTube ETL methods for the shared pipeline service."""

    async def youtube_daily_insight(
        self,
        session: AsyncSession,
        start_date=None,
        end_date=None,
        types: str = "auto",
        run_id: str | None = None,
    ) -> str:
        """Run YouTube Analytics ETL flow into ``youtube_daily_insight``."""

        async def extract(target_start, target_end):
            return await self._fetch_youtube_daily_insight(
                start_date=target_start,
                end_date=target_end,
            )

        async def stage(session_: AsyncSession, raw_rows: list, run_id_: str | None) -> int:
            return await stage_youtube_daily_insight_raw(
                session=session_,
                raw_rows=raw_rows,
                run_id=run_id_,
                source="youtube_daily_insight",
            )

        async def delete_window(session_: AsyncSession, target_start, target_end) -> int:
            return await delete_rows_in_date_window(
                session=session_,
                model_cls=YouTubeDailyInsight,
                window_start=target_start,
                window_end=target_end,
            )

        spec = DateWindowPipelineSpec(
            label="youtube_daily_insight",
            source="youtube_daily_insight",
            empty_metric_name="YouTube daily insight",
            date_column="date",
            auto_skip_model=YouTubeDailyInsight,
            extract=extract,
            stage=stage,
            parse=self._parse_youtube_daily_insight_dataframe,
            validate=validate_youtube_daily_insight_dataframe,
            build_rows=self._build_youtube_daily_insight_models,
            delete_window=delete_window,
            load_rows=upsert_youtube_daily_insight_rows,
        )
        return await self._run_date_window_pipeline(
            spec=spec,
            session=session,
            start_date=start_date,
            end_date=end_date,
            types=types,
            run_id=run_id,
        )

    async def youtube_media_insight(
        self,
        session: AsyncSession,
        start_date=None,
        end_date=None,
        types: str = "auto",
        run_id: str | None = None,
    ) -> str:
        """Run YouTube per-content snapshot ETL into ``youtube_media_insight``."""

        async def extract(target_start, target_end):
            return await self._fetch_youtube_media_insight(
                start_date=target_start,
                end_date=target_end,
            )

        async def stage(session_: AsyncSession, raw_rows: list, run_id_: str | None) -> int:
            return await stage_youtube_media_insight_raw(
                session=session_,
                raw_rows=raw_rows,
                run_id=run_id_,
                source="youtube_media_insight",
            )

        async def delete_window(session_: AsyncSession, target_start, target_end) -> int:
            return await delete_rows_in_date_window(
                session=session_,
                model_cls=YouTubeMediaInsight,
                window_start=target_start,
                window_end=target_end,
            )

        spec = DateWindowPipelineSpec(
            label="youtube_media_insight",
            source="youtube_media_insight",
            empty_metric_name="YouTube media insight",
            date_column="date",
            auto_skip_model=YouTubeMediaInsight,
            extract=extract,
            stage=stage,
            parse=self._parse_youtube_media_insight_dataframe,
            validate=validate_youtube_media_insight_dataframe,
            build_rows=self._build_youtube_media_insight_models,
            delete_window=delete_window,
            load_rows=upsert_youtube_media_insight_rows,
        )
        return await self._run_date_window_pipeline(
            spec=spec,
            session=session,
            start_date=start_date,
            end_date=end_date,
            types=types,
            run_id=run_id,
        )

