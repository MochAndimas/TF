"""Orchestrate TikTok account and media ETL pipelines."""

from datetime import datetime

from sqlalchemy.ext.asyncio import AsyncSession

from app.db.models.external_api import TikTokInsights, TikTokMediaInsights
from app.etl.load import (delete_rows_in_date_window, upsert_tiktok_insights_rows,
                          upsert_tiktok_media_insights_rows)
from app.etl.pipeline_core import DateWindowPipelineSpec
from app.etl.quality import validate_tiktok_insights_dataframe, validate_tiktok_media_insights_dataframe
from app.etl.staging import stage_tiktok_insights_raw, stage_tiktok_media_insights_raw


class TikTokPipelineMixin:
    """TikTok ETL methods for the shared pipeline service."""

    async def tiktok_insights(
        self,
        session: AsyncSession,
        start_date=None,
        end_date=None,
        types: str = "auto",
        run_id: str | None = None,
    ) -> str:
        """Run TikTok account-level Insights ETL into ``tiktok_insights``."""
        def resolve_snapshot_window(update_type, requested_start, requested_end):
            # Validate the public update mode (and manual payload shape), but
            # always date this point-in-time metric when it was actually read.
            self._resolve_date_window(update_type, requested_start, requested_end)
            snapshot_date = datetime.now().date()
            return snapshot_date, snapshot_date

        async def extract(target_start, target_end):
            return await self._fetch_tiktok_insights(start_date=target_start, end_date=target_end)

        async def stage(session_: AsyncSession, raw_rows: list, run_id_: str | None) -> int:
            return await stage_tiktok_insights_raw(
                session=session_,
                raw_rows=raw_rows,
                run_id=run_id_,
                source="tiktok_insights",
            )

        async def delete_window(session_: AsyncSession, target_start, target_end) -> int:
            # TikTok exposes account totals as a point-in-time snapshot, so the
            # extractor emits only one row dated at the actual snapshot date.
            # Replacing the full manual window would erase historical snapshots
            # that TikTok cannot return again.
            return await delete_rows_in_date_window(
                session=session_,
                model_cls=TikTokInsights,
                window_start=target_end,
                window_end=target_end,
            )

        spec = DateWindowPipelineSpec(
            label="tiktok_insights",
            source="tiktok_insights",
            empty_metric_name="TikTok insights",
            date_column="date",
            auto_skip_model=TikTokInsights,
            extract=extract,
            stage=stage,
            parse=self._parse_tiktok_insights_dataframe,
            validate=validate_tiktok_insights_dataframe,
            build_rows=self._build_tiktok_insights_models,
            delete_window=delete_window,
            load_rows=upsert_tiktok_insights_rows,
            resolve_window=resolve_snapshot_window,
        )
        return await self._run_date_window_pipeline(
            spec=spec,
            session=session,
            start_date=start_date,
            end_date=end_date,
            types=types,
            run_id=run_id,
        )

    async def tiktok_media_insights(
        self,
        session: AsyncSession,
        start_date=None,
        end_date=None,
        types: str = "auto",
        run_id: str | None = None,
    ) -> str:
        """Run TikTok video media Insights ETL into ``tiktok_media_insights``."""
        async def extract(target_start, target_end):
            return await self._fetch_tiktok_media_insights(start_date=target_start, end_date=target_end)

        async def stage(session_: AsyncSession, raw_rows: list, run_id_: str | None) -> int:
            return await stage_tiktok_media_insights_raw(
                session=session_,
                raw_rows=raw_rows,
                run_id=run_id_,
                source="tiktok_media_insights",
            )

        async def delete_window(session_: AsyncSession, target_start, target_end) -> int:
            return await delete_rows_in_date_window(
                session=session_,
                model_cls=TikTokMediaInsights,
                window_start=target_start,
                window_end=target_end,
            )

        spec = DateWindowPipelineSpec(
            label="tiktok_media_insights",
            source="tiktok_media_insights",
            empty_metric_name="TikTok media insights",
            date_column="date",
            auto_skip_model=TikTokMediaInsights,
            extract=extract,
            stage=stage,
            parse=self._parse_tiktok_media_insights_dataframe,
            validate=validate_tiktok_media_insights_dataframe,
            build_rows=self._build_tiktok_media_insights_models,
            delete_window=delete_window,
            load_rows=upsert_tiktok_media_insights_rows,
        )
        return await self._run_date_window_pipeline(
            spec=spec,
            session=session,
            start_date=start_date,
            end_date=end_date,
            types=types,
            run_id=run_id,
        )

