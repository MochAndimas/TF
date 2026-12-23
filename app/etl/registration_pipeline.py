"""Orchestrate registration sheet ETL pipelines."""

from sqlalchemy.ext.asyncio import AsyncSession

from app.db.models.external_api import DailyRegister, RegisUtmDaily
from app.etl.load import (delete_rows_in_date_window, upsert_daily_register_rows,
                          upsert_regis_utm_daily_rows)
from app.etl.pipeline_core import DateWindowPipelineSpec
from app.etl.quality import validate_daily_register_dataframe, validate_regis_utm_daily_dataframe
from app.etl.staging import stage_ads_raw


class RegistrationPipelineMixin:
    """Daily registration ETL methods for the shared pipeline service."""

    async def daily_register(
        self,
        session: AsyncSession,
        start_date=None,
        end_date=None,
        types: str = "auto",
        run_id: str | None = None,
    ) -> str:
        """Run daily registration ETL flow into ``daily_register``."""
        async def extract(_target_start, _target_end):
            return await self._fetch_daily_register_rows()

        async def stage(session_: AsyncSession, raw_rows: list, run_id_: str | None) -> int:
            return await stage_ads_raw(
                session=session_,
                raw_rows=raw_rows,
                run_id=run_id_,
                source="daily_register",
                range_name=self.extractor.daily_regis_sheet_range,
            )

        async def delete_window(session_: AsyncSession, target_start, target_end) -> int:
            return await delete_rows_in_date_window(
                session=session_,
                model_cls=DailyRegister,
                window_start=target_start,
                window_end=target_end,
            )

        spec = DateWindowPipelineSpec(
            label="daily_register",
            source="daily_register",
            empty_metric_name="Daily register",
            date_column="date",
            auto_skip_model=DailyRegister,
            extract=extract,
            stage=stage,
            parse=self._parse_daily_register_dataframe,
            validate=validate_daily_register_dataframe,
            build_rows=self._build_daily_register_models,
            delete_window=delete_window,
            load_rows=upsert_daily_register_rows,
        )
        return await self._run_date_window_pipeline(
            spec=spec,
            session=session,
            start_date=start_date,
            end_date=end_date,
            types=types,
            run_id=run_id,
        )

    async def regis_utm_daily(
        self,
        session: AsyncSession,
        start_date=None,
        end_date=None,
        types: str = "auto",
        run_id: str | None = None,
    ) -> str:
        """Run All Regis ETL into ``regis_utm_daily`` at date/source grain."""
        async def extract(_target_start, _target_end):
            return await self._fetch_regis_utm_daily_rows()

        async def stage(session_: AsyncSession, raw_rows: list, run_id_: str | None) -> int:
            return await stage_ads_raw(
                session=session_, raw_rows=raw_rows, run_id=run_id_,
                source="regis_utm_daily", range_name=self.extractor.regis_utm_sheet_range,
            )

        async def delete_window(session_: AsyncSession, target_start, target_end) -> int:
            return await delete_rows_in_date_window(
                session=session_, model_cls=RegisUtmDaily,
                window_start=target_start, window_end=target_end,
            )

        spec = DateWindowPipelineSpec(
            label="regis_utm_daily", source="regis_utm_daily", empty_metric_name="Regis UTM",
            date_column="date", auto_skip_model=RegisUtmDaily, extract=extract, stage=stage,
            parse=self._parse_regis_utm_daily_dataframe,
            validate=validate_regis_utm_daily_dataframe,
            build_rows=self._build_regis_utm_daily_models,
            delete_window=delete_window, load_rows=upsert_regis_utm_daily_rows,
        )
        return await self._run_date_window_pipeline(
            spec=spec, session=session, start_date=start_date, end_date=end_date,
            types=types, run_id=run_id,
        )

