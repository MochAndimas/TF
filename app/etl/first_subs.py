"""Orchestration for the first-subscription sheet pipeline."""

from app.db.models.external_api import FirstSubs
from app.etl.load import build_first_subs_rows, delete_rows_in_date_window, upsert_first_subs_rows
from app.etl.pipeline_core import DateWindowPipelineSpec
from app.etl.quality import validate_first_subs_dataframe
from app.etl.staging import stage_ads_raw
from app.etl.subscription_transform import parse_first_subs_dataframe


async def run_first_subs(pipeline, session, start_date=None, end_date=None,
                         types="auto", run_id=None) -> str:
    """Replace the requested first-subscription window using the shared runner."""
    async def extract(_start, _end):
        return await pipeline.extractor.fetch_first_subs_rows()

    async def stage(session_, raw_rows, run_id_):
        return await stage_ads_raw(
            session_, raw_rows, run_id=run_id_, source="first_subs",
            range_name=pipeline.extractor.first_subs_sheet_range,
        )

    async def delete_window(session_, target_start, target_end):
        return await delete_rows_in_date_window(
            session_, FirstSubs, window_start=target_start, window_end=target_end,
        )

    return await pipeline._run_date_window_pipeline(
        spec=DateWindowPipelineSpec(
            label="first_subs", source="first_subs", empty_metric_name="First Subs",
            date_column="date", auto_skip_model=FirstSubs,
            extract=extract, stage=stage, parse=parse_first_subs_dataframe,
            validate=validate_first_subs_dataframe, build_rows=build_first_subs_rows,
            delete_window=delete_window, load_rows=upsert_first_subs_rows,
        ),
        session=session, start_date=start_date, end_date=end_date, types=types, run_id=run_id,
    )
