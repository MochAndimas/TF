"""Orchestration for the all-subscription sheet pipeline."""

from app.db.models.external_api import AllSubscription
from app.etl.load import build_all_subscription_rows, delete_rows_in_date_window, upsert_all_subscription_rows
from app.etl.pipeline_core import DateWindowPipelineSpec
from app.etl.quality import validate_all_subscription_dataframe
from app.etl.staging import stage_ads_raw
from app.etl.subscription_transform import parse_all_subscription_dataframe


async def run_all_subscription(pipeline, session, start_date=None, end_date=None,
                               types="auto", run_id=None) -> str:
    """Replace the requested subscription window using the shared runner."""
    async def extract(_start, _end):
        return await pipeline.extractor.fetch_all_subscription_rows()

    async def stage(session_, raw_rows, run_id_):
        return await stage_ads_raw(
            session_, raw_rows, run_id=run_id_, source="all_subscription",
            range_name=pipeline.extractor.all_subscription_sheet_range,
        )

    async def delete_window(session_, target_start, target_end):
        return await delete_rows_in_date_window(
            session_, AllSubscription, window_start=target_start, window_end=target_end,
        )

    return await pipeline._run_date_window_pipeline(
        spec=DateWindowPipelineSpec(
            label="all_subscription", source="all_subscription", empty_metric_name="All Subscription",
            date_column="date", auto_skip_model=AllSubscription,
            extract=extract, stage=stage, parse=parse_all_subscription_dataframe,
            validate=validate_all_subscription_dataframe, build_rows=build_all_subscription_rows,
            delete_window=delete_window, load_rows=upsert_all_subscription_rows,
        ),
        session=session, start_date=start_date, end_date=end_date, types=types, run_id=run_id,
    )
