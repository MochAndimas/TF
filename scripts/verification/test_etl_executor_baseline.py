"""Preserve executor dispatch arguments against the pre-refactor workspace."""

import asyncio
import json
from contextlib import ExitStack
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import AsyncMock, patch

import pytest
from fastapi import HTTPException

from app.etl import job_runner
from app.etl.adjust import sheet_sync


SNAPSHOT = Path(__file__).parent / "fixtures" / "etl_executor_baseline.json"


def normalize(value):
    if isinstance(value, type):
        return f"{value.__module__}.{value.__qualname__}"
    if isinstance(value, dict):
        return {key: normalize(item) for key, item in value.items()}
    if isinstance(value, (tuple, list)):
        return [normalize(item) for item in value]
    return value


async def collect_executor_calls():
    result = {}
    excluded = {"tools_fixed_cost"}
    for source, executor in job_runner.PIPELINE_EXECUTORS.items():
        if source in excluded:
            continue  # This registry entry is already a direct external function.
        calls = []

        async def record(name, *args, **kwargs):
            calls.append({"target": name, "args": normalize(args), "kwargs": normalize(kwargs)})
            return "synthetic result"

        class Pipeline:
            extractor = "synthetic extractor"

            def __getattr__(self, name):
                async def call(*args, **kwargs):
                    return await record(name, *args, **kwargs)
                return call

        with ExitStack() as stack:
            for name in ("rebuild_unique_campaign", "process_callbacks", "run_gpt_ads", "run_acquisition", "run_ois"):
                async def target(*args, _name=name, **kwargs):
                    return await record(_name, *args, **kwargs)
                stack.enter_context(patch.object(job_runner, name, target))
            stack.enter_context(patch.object(sheet_sync, "sync_register_sheet", AsyncMock(return_value="synthetic sync")))
            response = await executor(Pipeline(), "synthetic session", "manual", "start", "end", "run-id")
        result[source] = {"calls": calls, "response": response}
    return result


def test_executor_calls_match_pre_refactor_baseline():
    expected = json.loads(SNAPSHOT.read_text(encoding="utf-8"))
    assert asyncio.run(collect_executor_calls()) == expected


def test_auto_executor_forwards_mode_and_window():
    pipeline = SimpleNamespace(tiktok_insights=AsyncMock(return_value="synthetic result"))
    result = asyncio.run(job_runner.PIPELINE_EXECUTORS["tiktok_insights"](
        pipeline, "session", "auto", "start", "end", "run-id",
    ))
    assert result == "synthetic result"
    pipeline.tiktok_insights.assert_awaited_once_with(
        types="auto", start_date="start", end_date="end", session="session", run_id="run-id",
    )


def test_adjust_sync_failure_rolls_back_and_retains_message():
    session = SimpleNamespace(rollback=AsyncMock())
    with patch.object(job_runner, "process_callbacks", AsyncMock(return_value="processed")), \
         patch.object(sheet_sync, "sync_register_sheet", AsyncMock(side_effect=RuntimeError("synthetic"))):
        with pytest.raises(HTTPException) as error:
            asyncio.run(job_runner._run_adjust_callbacks(None, session, "manual", "start", "end", "run-id"))
    assert error.value.status_code == 502
    assert error.value.detail == "Adjust callbacks processed; register GSheet sync failed. Retry the Adjust ETL to resume safely."
    session.rollback.assert_awaited_once()
