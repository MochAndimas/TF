"""Orchestrate Instagram account and media ETL pipelines."""

from datetime import timedelta

from sqlalchemy import func, select
from sqlalchemy.ext.asyncio import AsyncSession

from app.db.models.external_api import InstagramInsights, InstagramMediaInsights
from app.etl.load import (delete_rows_in_date_window, upsert_instagram_insights_rows,
                          upsert_instagram_media_insights_rows)
from app.etl.pipeline_core import DateWindowPipelineSpec
from app.etl.quality import validate_instagram_insights_dataframe, validate_instagram_media_insights_dataframe
from app.etl.staging import stage_instagram_insights_raw, stage_instagram_media_insights_raw


class InstagramPipelineMixin:
    """Instagram ETL methods for the shared pipeline service."""

    async def instagram_insights(
        self,
        session: AsyncSession,
        start_date=None,
        end_date=None,
        types: str = "auto",
        run_id: str | None = None,
    ) -> str:
        """Run Instagram Insights ETL flow into ``instagram_insights``."""
        existing_total_followers: dict = {}
        snapshot_date = None

        async def extract(target_start, target_end):
            refresh_from = max(target_start, target_end - timedelta(days=30))
            existing_rows = await session.execute(
                select(
                    InstagramInsights.date,
                    InstagramInsights.new_followers,
                    InstagramInsights.unfollowers,
                ).where(
                    InstagramInsights.date.between(target_start, refresh_from - timedelta(days=1))
                )
            )
            cached_follow_activity = {
                row.date: {
                    "followers": int(row.new_followers or 0),
                    "unfollowers": int(row.unfollowers or 0),
                }
                for row in existing_rows
            }
            media_totals_result = await session.execute(
                select(
                    InstagramMediaInsights.date,
                    func.sum(InstagramMediaInsights.likes).label("likes"),
                    func.sum(InstagramMediaInsights.comments).label("comments"),
                    func.sum(InstagramMediaInsights.shares).label("shares"),
                    func.sum(InstagramMediaInsights.saves).label("saves"),
                )
                .where(InstagramMediaInsights.date.between(target_start, target_end))
                .group_by(InstagramMediaInsights.date)
            )
            cached_media_totals = {
                row.date: {
                    "likes": int(row.likes or 0),
                    "comments": int(row.comments or 0),
                    "shares": int(row.shares or 0),
                    "saves": int(row.saves or 0),
                }
                for row in media_totals_result
            }
            return await self._fetch_instagram_insights(
                start_date=target_start,
                end_date=target_end,
                cached_follow_activity=cached_follow_activity,
                cached_media_totals=cached_media_totals,
            )

        async def stage(session_: AsyncSession, raw_rows: list, run_id_: str | None) -> int:
            return await stage_instagram_insights_raw(
                session=session_,
                raw_rows=raw_rows,
                run_id=run_id_,
                source="instagram_insights",
            )

        async def delete_window(session_: AsyncSession, target_start, target_end) -> int:
            nonlocal existing_total_followers, snapshot_date
            snapshot_date = target_end if target_start == target_end else None
            existing_rows = await session_.execute(
                select(
                    InstagramInsights.date,
                    InstagramInsights.total_followers,
                ).where(InstagramInsights.date.between(target_start, target_end))
            )
            existing_total_followers = {
                row.date: int(row.total_followers or 0)
                for row in existing_rows
                if int(row.total_followers or 0) > 0
            }
            return await delete_rows_in_date_window(
                session=session_,
                model_cls=InstagramInsights,
                window_start=target_start,
                window_end=target_end,
            )

        async def load_rows(session_: AsyncSession, rows: list[dict]) -> None:
            safe_rows = []
            for row in rows:
                safe_row = dict(row)
                row_date = safe_row.get("date")
                if row_date in existing_total_followers:
                    safe_row["total_followers"] = existing_total_followers[row_date]
                elif snapshot_date is not None and row_date != snapshot_date:
                    safe_row["total_followers"] = 0
                safe_rows.append(safe_row)
            await upsert_instagram_insights_rows(session=session_, rows=safe_rows)

        spec = DateWindowPipelineSpec(
            label="instagram_insights",
            source="instagram_insights",
            empty_metric_name="Instagram insights",
            date_column="date",
            auto_skip_model=InstagramInsights,
            extract=extract,
            stage=stage,
            parse=self._parse_instagram_insights_dataframe,
            validate=validate_instagram_insights_dataframe,
            build_rows=self._build_instagram_insights_models,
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

    async def instagram_media_insights(
        self,
        session: AsyncSession,
        start_date=None,
        end_date=None,
        types: str = "auto",
        run_id: str | None = None,
    ) -> str:
        """Run Instagram post/reels media Insights ETL into ``instagram_media_insights``."""
        async def extract(target_start, target_end):
            return await self._fetch_instagram_media_insights(start_date=target_start, end_date=target_end)

        async def stage(session_: AsyncSession, raw_rows: list, run_id_: str | None) -> int:
            return await stage_instagram_media_insights_raw(
                session=session_,
                raw_rows=raw_rows,
                run_id=run_id_,
                source="instagram_media_insights",
            )

        async def delete_window(session_: AsyncSession, target_start, target_end) -> int:
            return await delete_rows_in_date_window(
                session=session_,
                model_cls=InstagramMediaInsights,
                window_start=target_start,
                window_end=target_end,
            )

        spec = DateWindowPipelineSpec(
            label="instagram_media_insights",
            source="instagram_media_insights",
            empty_metric_name="Instagram media insights",
            date_column="date",
            auto_skip_model=InstagramMediaInsights,
            extract=extract,
            stage=stage,
            parse=self._parse_instagram_media_insights_dataframe,
            validate=validate_instagram_media_insights_dataframe,
            build_rows=self._build_instagram_media_insights_models,
            delete_window=delete_window,
            load_rows=upsert_instagram_media_insights_rows,
        )
        return await self._run_date_window_pipeline(
            spec=spec,
            session=session,
            start_date=start_date,
            end_date=end_date,
            types=types,
            run_id=run_id,
        )

