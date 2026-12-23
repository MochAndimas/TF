"""Orchestrate daily aggregate deposit sheet pipelines."""

from sqlalchemy.ext.asyncio import AsyncSession

from app.db.models.external_api import AllDepo, FirstDepo
from app.etl.deposit_aggregate_transform import parse_all_depo_dataframe, parse_first_depo_dataframe
from app.etl.load import (build_all_depo_rows, build_first_depo_rows, delete_rows_in_date_window,
                          upsert_all_depo_rows, upsert_first_depo_rows)
from app.etl.pipeline_core import DateWindowPipelineSpec
from app.etl.quality import validate_all_depo_dataframe, validate_first_depo_dataframe
from app.etl.staging import stage_ads_raw


async def run_all_depo(pipeline, session: AsyncSession, start_date=None, end_date=None,
                   types: str = "auto", run_id: str | None = None) -> str:
    """Replace the selected daily aggregate window from ALL DEPO."""
    async def extract(_start, _end):
        return await pipeline.extractor.fetch_all_depo_rows()

    async def stage(session_, raw_rows, run_id_):
        return await stage_ads_raw(
            session_, raw_rows, run_id=run_id_, source="all_depo",
            range_name=pipeline.extractor.all_depo_sheet_range,
        )

    async def delete_window(session_, target_start, target_end):
        return await delete_rows_in_date_window(
            session_, AllDepo, window_start=target_start, window_end=target_end,
        )

    return await pipeline._run_date_window_pipeline(
        spec=DateWindowPipelineSpec(
            label="all_depo", source="all_depo", empty_metric_name="All Depo",
            date_column="date", auto_skip_model=AllDepo,
            extract=extract, stage=stage, parse=parse_all_depo_dataframe,
            validate=validate_all_depo_dataframe, build_rows=build_all_depo_rows,
            delete_window=delete_window, load_rows=upsert_all_depo_rows,
        ),
        session=session, start_date=start_date, end_date=end_date, types=types, run_id=run_id,
    )


async def run_first_depo(pipeline, session: AsyncSession, start_date=None, end_date=None,
                   types: str = "auto", run_id: str | None = None) -> str:
    """Replace the selected daily aggregate window from FIRST DEPO."""
    async def extract(_start, _end):
        return await pipeline.extractor.fetch_first_depo_rows()

    async def stage(session_, raw_rows, run_id_):
        return await stage_ads_raw(
            session_, raw_rows, run_id=run_id_, source="first_depo",
            range_name=pipeline.extractor.first_depo_sheet_range,
        )

    async def delete_window(session_, target_start, target_end):
        return await delete_rows_in_date_window(
            session_, FirstDepo, window_start=target_start, window_end=target_end,
        )

    return await pipeline._run_date_window_pipeline(
        spec=DateWindowPipelineSpec(
            label="first_depo", source="first_depo", empty_metric_name="First Depo",
            date_column="date", auto_skip_model=FirstDepo,
            extract=extract, stage=stage, parse=parse_first_depo_dataframe,
            validate=validate_first_depo_dataframe, build_rows=build_first_depo_rows,
            delete_window=delete_window, load_rows=upsert_first_depo_rows,
        ),
        session=session, start_date=start_date, end_date=end_date, types=types, run_id=run_id,
    )

