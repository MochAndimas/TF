"""Orchestrate first-deposit and MS deposit ETL pipelines."""

from sqlalchemy.ext.asyncio import AsyncSession

from app.db.models.external_api import DataDepo, DataDepoBa, DataMsDeposit
from app.etl.load import (delete_first_deposit_rows_in_window, delete_first_deposit_ba_rows_in_window,
                          delete_ms_deposit_rows_in_window, upsert_first_deposit_rows,
                          upsert_first_deposit_ba_rows, upsert_ms_deposit_rows)
from app.etl.pipeline_core import DateWindowPipelineSpec
from app.etl.quality import validate_first_deposit_dataframe, validate_ms_deposit_dataframe
from app.etl.staging import stage_first_deposit_raw, stage_ms_deposit_raw


class DepositSourcePipelineMixin:
    """Deposit source ETL methods for the shared pipeline service."""

    async def first_deposit(
        self,
        session: AsyncSession,
        start_date=None,
        end_date=None,
        types: str = "auto",
        run_id: str | None = None,
    ) -> str:
        """Run the end-to-end first-deposit ETL flow into ``data_depo``.

        This pipeline follows the same orchestration pattern as ads and GA4:
        resolve window, extract JSON payload, stage raw records, transform,
        validate, and finally upsert the normalized rows into the target table.

        Args:
            session (AsyncSession): Active database session.
            start_date: Requested manual start date.
            end_date: Requested manual end date.
            types (str): Update mode, either ``auto`` or ``manual``.
            run_id (str | None): ETL run identifier used for traceability.

        Returns:
            str: User-facing ETL status message.

        Raises:
            fastapi.HTTPException: Raised when extraction, DQ, or load fails.
        """
        async def extract(_target_start, _target_end):
            return await self._fetch_first_deposit_records()

        async def stage(session_: AsyncSession, raw_rows: list, run_id_: str | None) -> int:
            return await stage_first_deposit_raw(
                session=session_,
                raw_rows=raw_rows,
                run_id=run_id_,
                source="first_deposit",
            )

        async def delete_window(session_: AsyncSession, target_start, target_end) -> int:
            return await delete_first_deposit_rows_in_window(
                session=session_,
                window_start=target_start,
                window_end=target_end,
            )

        spec = DateWindowPipelineSpec(
            label="first_deposit",
            source="first_deposit",
            empty_metric_name="First deposit",
            date_column="tanggal_regis",
            auto_skip_model=DataDepo,
            extract=extract,
            stage=stage,
            parse=self._parse_first_deposit_dataframe,
            validate=validate_first_deposit_dataframe,
            build_rows=self._build_first_deposit_models,
            delete_window=delete_window,
            load_rows=upsert_first_deposit_rows,
        )
        return await self._run_date_window_pipeline(
            spec=spec,
            session=session,
            start_date=start_date,
            end_date=end_date,
            types=types,
            run_id=run_id,
        )

    async def first_deposit_ba(
        self,
        session: AsyncSession,
        start_date=None,
        end_date=None,
        types: str = "auto",
        run_id: str | None = None,
    ) -> str:
        """Run the BA first-deposit ETL flow into ``data_depo_ba``."""
        async def extract(_target_start, _target_end):
            return await self._fetch_first_deposit_records()

        async def stage(session_: AsyncSession, raw_rows: list, run_id_: str | None) -> int:
            return await stage_first_deposit_raw(
                session=session_,
                raw_rows=raw_rows,
                run_id=run_id_,
                source="first_deposit_ba",
            )

        async def delete_window(session_: AsyncSession, target_start, target_end) -> int:
            return await delete_first_deposit_ba_rows_in_window(
                session=session_,
                window_start=target_start,
                window_end=target_end,
            )

        spec = DateWindowPipelineSpec(
            label="first_deposit_ba",
            source="first_deposit_ba",
            empty_metric_name="BA first deposit",
            date_column="tanggal_regis",
            auto_skip_model=DataDepoBa,
            extract=extract,
            stage=stage,
            parse=self._parse_first_deposit_ba_dataframe,
            validate=validate_first_deposit_dataframe,
            build_rows=self._build_first_deposit_ba_models,
            delete_window=delete_window,
            load_rows=upsert_first_deposit_ba_rows,
        )
        return await self._run_date_window_pipeline(
            spec=spec,
            session=session,
            start_date=start_date,
            end_date=end_date,
            types=types,
            run_id=run_id,
        )

    async def ms_deposit(
        self,
        session: AsyncSession,
        start_date=None,
        end_date=None,
        types: str = "auto",
        run_id: str | None = None,
    ) -> str:
        """Run the MS1 deposit/activity ETL flow into ``data_ms_deposit``."""
        async def extract(_target_start, _target_end):
            return await self._fetch_ms_deposit_records()

        async def stage(session_: AsyncSession, raw_rows: list, run_id_: str | None) -> int:
            return await stage_ms_deposit_raw(
                session=session_,
                raw_rows=raw_rows,
                run_id=run_id_,
                source="ms_deposit",
            )

        async def delete_window(session_: AsyncSession, target_start, target_end) -> int:
            return await delete_ms_deposit_rows_in_window(
                session=session_,
                window_start=target_start,
                window_end=target_end,
            )

        spec = DateWindowPipelineSpec(
            label="ms_deposit",
            source="ms_deposit",
            empty_metric_name="MS deposit",
            date_column="last_activity",
            auto_skip_model=DataMsDeposit,
            extract=extract,
            stage=stage,
            parse=self._parse_ms_deposit_dataframe,
            validate=validate_ms_deposit_dataframe,
            build_rows=self._build_ms_deposit_models,
            delete_window=delete_window,
            load_rows=upsert_ms_deposit_rows,
        )
        return await self._run_date_window_pipeline(
            spec=spec,
            session=session,
            start_date=start_date,
            end_date=end_date,
            types=types,
            run_id=run_id,
        )

