"""Install ETL orchestration for Play Console and App Store Connect."""

from datetime import datetime, timedelta

from sqlalchemy.ext.asyncio import AsyncSession

from app.db.models.external_api import AppleInstall, PlayConsoleInstallMetrics
from app.etl.load import (delete_apple_install_rows_in_window, delete_play_console_install_rows_in_window,
                          upsert_apple_install_rows, upsert_play_console_install_rows)
from app.etl.pipeline_core import DateWindowPipelineSpec
from app.etl.quality import validate_apple_install_dataframe, validate_play_console_install_dataframe
from app.etl.staging import stage_apple_install_raw, stage_play_console_install_raw


class InstallPipelineMixin:
    """Install ETL methods used by the shared pipeline service."""

    async def play_console_install_metrics(
        self,
        session: AsyncSession,
        start_date=None,
        end_date=None,
        types: str = "auto",
        run_id: str | None = None,
    ) -> str:
        """Run Google Play Console install/acquisition ETL."""
        async def extract(target_start, target_end):
            return await self._fetch_play_console_install_metrics(target_start, target_end)

        async def stage(session_: AsyncSession, raw_rows: list, run_id_: str | None) -> int:
            return await stage_play_console_install_raw(
                session=session_,
                raw_rows=raw_rows,
                run_id=run_id_,
                source="play_console_install_metrics",
            )

        async def delete_window(session_: AsyncSession, target_start, target_end) -> int:
            return await delete_play_console_install_rows_in_window(
                session=session_,
                window_start=target_start,
                window_end=target_end,
            )

        spec = DateWindowPipelineSpec(
            label="play_console_install_metrics",
            source="play_console_install_metrics",
            empty_metric_name="Play Console install metrics",
            date_column="date",
            auto_skip_model=PlayConsoleInstallMetrics,
            extract=extract,
            stage=stage,
            parse=self._parse_play_console_install_dataframe,
            validate=validate_play_console_install_dataframe,
            build_rows=self._build_play_console_install_models,
            delete_window=delete_window,
            load_rows=upsert_play_console_install_rows,
        )
        return await self._run_date_window_pipeline(
            spec=spec,
            session=session,
            start_date=start_date,
            end_date=end_date,
            types=types,
            run_id=run_id,
        )

    async def apple_install(
        self,
        session: AsyncSession,
        start_date=None,
        end_date=None,
        types: str = "auto",
        run_id: str | None = None,
    ) -> str:
        """Run date-grain ongoing App Store Connect install ETL."""
        return await self._run_apple_install_pipeline(
            session=session,
            start_date=start_date,
            end_date=end_date,
            types=types,
            run_id=run_id,
            source="apple_install",
            access_type="ONGOING",
        )

    async def apple_install_snapshot(
        self,
        session: AsyncSession,
        start_date=None,
        end_date=None,
        types: str = "manual",
        run_id: str | None = None,
    ) -> str:
        """Run one-time historical App Store Connect install ETL."""
        if types != "manual":
            raise ValueError("Apple one-time snapshot can only run in manual mode.")
        return await self._run_apple_install_pipeline(
            session=session,
            start_date=start_date,
            end_date=end_date,
            types=types,
            run_id=run_id,
            source="apple_install_snapshot",
            access_type="ONE_TIME_SNAPSHOT",
        )

    async def apple_report_request(
        self,
        session: AsyncSession,
        start_date=None,
        end_date=None,
        types: str = "manual",
        run_id: str | None = None,
    ) -> str:
        """Ensure the one-time App Store Connect Analytics Report Request exists."""
        request_id = await self.extractor.request_apple_analytics_report(access_type="ONE_TIME_SNAPSHOT")
        return f"Apple one-time analytics report request is ready. Request ID: {request_id}"

    async def _run_apple_install_pipeline(
        self,
        *,
        session: AsyncSession,
        start_date,
        end_date,
        types: str,
        run_id: str | None,
        source: str,
        access_type: str,
    ) -> str:
        """Run the shared ongoing/snapshot App Store Connect pipeline."""
        async def extract(target_start, target_end):
            if access_type == "ONE_TIME_SNAPSHOT":
                return await self._fetch_apple_install_snapshot(target_start, target_end)
            return await self._fetch_apple_install(target_start, target_end)

        async def stage(session_: AsyncSession, raw_rows: list, run_id_: str | None) -> int:
            return await stage_apple_install_raw(
                session=session_,
                raw_rows=raw_rows,
                run_id=run_id_,
                source=source,
            )

        async def delete_window(session_: AsyncSession, target_start, target_end) -> int:
            return await delete_apple_install_rows_in_window(
                session=session_,
                window_start=target_start,
                window_end=target_end,
            )

        def resolve_window(mode, requested_start, requested_end):
            if mode == "auto":
                complete_date = datetime.now().date() - timedelta(days=5)
                return complete_date, complete_date
            return self._resolve_date_window(mode, requested_start, requested_end)

        spec = DateWindowPipelineSpec(
            label=source,
            source=source,
            empty_metric_name="Apple install metrics",
            date_column="date",
            auto_skip_model=AppleInstall,
            extract=extract,
            stage=stage,
            parse=self._parse_apple_install_dataframe,
            validate=validate_apple_install_dataframe,
            build_rows=self._build_apple_install_models,
            delete_window=delete_window,
            load_rows=upsert_apple_install_rows,
            resolve_window=resolve_window if access_type == "ONGOING" else None,
        )
        return await self._run_date_window_pipeline(
            spec=spec,
            session=session,
            start_date=start_date,
            end_date=end_date,
            types=types,
            run_id=run_id,
        )

