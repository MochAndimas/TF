"""Orchestration for app-attributed first deposits."""

from app.db.models.external_api import DataDepo
from app.etl.load import delete_first_deposit_rows_in_window, upsert_first_deposit_rows
from app.etl.pipeline_core import DateWindowPipelineSpec
from app.etl.quality import validate_first_deposit_dataframe
from app.etl.staging import stage_first_deposit_raw
from app.etl.transform import parse_app_first_deposit_dataframe


async def run_app_first_deposit(pipeline, session, start_date=None, end_date=None,
                                types="auto", run_id=None) -> str:
    """Run the app source through the existing date-window pipeline runner."""
    async def extract(_start, _end):
        return await pipeline.extractor.fetch_app_first_deposit_records()

    async def stage(session_, raw_rows, run_id_):
        return await stage_first_deposit_raw(
            session=session_, raw_rows=raw_rows, run_id=run_id_,
            source="app_first_deposit",
        )

    async def delete_window(session_, target_start, target_end):
        return await delete_first_deposit_rows_in_window(
            session=session_, window_start=target_start, window_end=target_end,
            app_source=True,
        )

    spec = DateWindowPipelineSpec(
        label="app_first_deposit", source="app_first_deposit",
        empty_metric_name="App first deposit", date_column="tanggal_regis",
        auto_skip_model=DataDepo, extract=extract, stage=stage,
        parse=parse_app_first_deposit_dataframe,
        validate=validate_first_deposit_dataframe,
        build_rows=pipeline._build_first_deposit_models,
        delete_window=delete_window, load_rows=upsert_first_deposit_rows,
    )
    return await pipeline._run_date_window_pipeline(
        spec=spec, session=session, start_date=start_date, end_date=end_date,
        types=types, run_id=run_id,
    )
