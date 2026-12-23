"""Verify paid app attribution mapping and shared-table replacement isolation."""
import asyncio
from datetime import date, datetime

import pytest
from sqlalchemy import select
from sqlalchemy.ext.asyncio import AsyncSession, create_async_engine
from sqlalchemy.orm import sessionmaker

from app.db.base import SqliteBase
import app.db.models  # noqa: F401
from app.db.models.external_api import DataDepo
from app.etl.load import upsert_first_deposit_rows, delete_first_deposit_rows_in_window

@pytest.fixture
def db_session_factory(tmp_path):
    """Return an isolated async-session factory backed by a temp SQLite file."""

    async def make_async_factory():
        db_path = tmp_path / "etl_integration.db"
        engine = create_async_engine(f"sqlite+aiosqlite:///{db_path}")
        async with engine.begin() as connection:
            await connection.run_sync(SqliteBase.metadata.create_all)
        return engine, sessionmaker(bind=engine, expire_on_commit=False, class_=AsyncSession)

    engine, factory = asyncio.run(make_async_factory())
    try:
        yield factory
    finally:
        asyncio.run(engine.dispose())


def test_app_first_deposit_maps_exact_sources_and_campaigns():
    from app.etl.transform import parse_app_first_deposit_dataframe
    base = {"id": "10", "email": "test@example.com", "tgl_regis": "2026-11-01",
            "campaign_id": "120250377992030267", "Status\nNew / Existing": "New",
            "First Depo $": "25.50", "tracker_token": "ignored"}
    rows = [{**base, "id": str(i), "source_name": source}
            for i, source in enumerate((" Google ", "facebook", "off_facebook", "organic",
                                        "tiktok", "facebook_extra", "", None), 1)]
    parsed = parse_app_first_deposit_dataframe(rows)
    assert list(parsed.tag) == ["google", "facebook", "off_facebook"]
    assert list(parsed.campaign_id) == ["120250377992030267"] * 3
    assert list(parsed.first_depo) == [25.5] * 3
    assert "tracker_token" not in parsed.columns
    assert list(parsed.protection) == [0, 0, 0]
    assert parse_app_first_deposit_dataframe([{**base, "source_name": "google", "First Depo $": "0"}]).empty


def test_app_first_deposit_rejects_missing_attribution_columns():
    from app.etl.transform import parse_app_first_deposit_dataframe
    with pytest.raises(ValueError, match="Missing app first deposit columns"):
        parse_app_first_deposit_dataframe([{"id": "1"}])

def test_first_deposit_source_replacement_preserves_other_tab(db_session_factory):
    from app.etl.load import build_first_deposit_rows
    from app.etl.transform import parse_first_deposit_dataframe

    async def run_test():
        async with db_session_factory() as session:
            raw = {"id": "1", "email": "a@example.com", "tgl_regis": "2026-11-01",
                   "campaignid": "C1", "Status\nNew / Existing": "New", "First Depo $": "10"}
            frame = parse_first_deposit_dataframe(
                [{**raw, "id": str(i), "tag": tag} for i, tag in enumerate(
                    ("CP1Google", "google", "facebook", "off_facebook"), 1)],
                tag_pattern=r".*",
            )
            rows = build_first_deposit_rows(frame, date(2026, 11, 2))
            await upsert_first_deposit_rows(session, rows)
            await session.commit()
            await delete_first_deposit_rows_in_window(
                session, window_start=date(2026, 11, 1), window_end=date(2026, 11, 1))
            assert set((await session.scalars(select(DataDepo.tag))).all()) == {
                "google", "facebook", "off_facebook"}
            await upsert_first_deposit_rows(session, [rows[0]])
            await delete_first_deposit_rows_in_window(
                session, window_start=date(2026, 11, 1), window_end=date(2026, 11, 1), app_source=True)
            assert (await session.scalars(select(DataDepo.tag))).all() == ["CP1Google"]
            await session.commit()
    asyncio.run(run_test())


def test_app_pipeline_is_idempotent_and_keeps_raw_regis(db_session_factory):
    from types import SimpleNamespace
    from unittest.mock import AsyncMock
    from app.etl.pipelines import GoogleSheetApi
    from app.etl.pipeline_core import DateWindowPipelineRunner
    from app.etl.transform import parse_first_deposit_dataframe
    from app.etl.load import build_first_deposit_rows

    async def run_test():
        base = {"id": "10", "email": "a@example.com", "tgl_regis": "2026-11-01",
                "campaign_id": "123", "Status\nNew / Existing": "New", "First Depo $": "25"}
        extractor = SimpleNamespace(fetch_app_first_deposit_records=AsyncMock(return_value=[
            {**base, "source_name": "google"},
            {**base, "id": "11", "source_name": "organic"},
        ]))
        pipeline = GoogleSheetApi.__new__(GoogleSheetApi)
        DateWindowPipelineRunner.__init__(pipeline)
        pipeline.extractor = extractor
        async with db_session_factory() as session:
            raw = parse_first_deposit_dataframe([
                {**base, "id": "9", "campaignid": "123", "tag": "CP1Google"}])
            await upsert_first_deposit_rows(session, build_first_deposit_rows(raw, date(2026, 11, 2)))
            await session.commit()
            for _ in range(2):
                await pipeline.app_first_deposit(session, date(2026, 11, 1), date(2026, 11, 1), "manual")
            rows = (await session.scalars(select(DataDepo))).all()
            assert sorted((r.user_id, r.tag, r.first_depo) for r in rows) == [
                (9, "CP1Google", 25.0), (10, "google", 25.0)]
            extractor.fetch_app_first_deposit_records.return_value = []
            await pipeline.app_first_deposit(session, date(2026, 11, 1), date(2026, 11, 1), "manual")
            assert (await session.scalars(select(DataDepo.tag))).all() == ["CP1Google"]
    asyncio.run(run_test())


def test_app_pipeline_filters_window_and_upserts_duplicate_keys(db_session_factory):
    from types import SimpleNamespace
    from unittest.mock import AsyncMock
    from app.etl.pipeline_core import DateWindowPipelineRunner
    from app.etl.pipelines import GoogleSheetApi

    async def run_test():
        base = {"id": "10", "email": "test@example.com", "tgl_regis": "2026-11-01",
                "campaign_id": "123", "Status\nNew / Existing": "New",
                "First Depo $": "25", "source_name": "google"}
        extractor = SimpleNamespace(fetch_app_first_deposit_records=AsyncMock(return_value=[
            base, {**base, "First Depo $": "30"},
            {**base, "id": "11", "tgl_regis": "2026-11-02"},
        ]))
        pipeline = GoogleSheetApi.__new__(GoogleSheetApi)
        DateWindowPipelineRunner.__init__(pipeline)
        pipeline.extractor = extractor
        async with db_session_factory() as session:
            message = await pipeline.app_first_deposit(
                session, date(2026, 11, 1), date(2026, 11, 1), "manual", "window-test")
            rows = (await session.scalars(select(DataDepo))).all()
            assert message == "Data is being updated!"
            assert [(row.user_id, row.first_depo) for row in rows] == [(10, 30.0)]

    asyncio.run(run_test())


def test_app_pipeline_failed_load_rolls_back_target_but_keeps_staging(db_session_factory, monkeypatch):
    from types import SimpleNamespace
    from unittest.mock import AsyncMock
    from fastapi import HTTPException
    from app.db.models.external_api import StgAdsRaw
    from app.etl import app_first_deposit, pipelines
    from app.etl.pipeline_core import DateWindowPipelineRunner
    from app.etl.transform import parse_app_first_deposit_dataframe
    from app.etl.load import build_first_deposit_rows

    async def run_test():
        base = {"id": "10", "email": "test@example.com", "tgl_regis": "2026-11-01",
                "campaign_id": "123", "Status\nNew / Existing": "New",
                "First Depo $": "25", "source_name": "google"}
        pipeline = pipelines.GoogleSheetApi.__new__(pipelines.GoogleSheetApi)
        DateWindowPipelineRunner.__init__(pipeline)
        pipeline.extractor = SimpleNamespace(fetch_app_first_deposit_records=AsyncMock(
            return_value=[{**base, "First Depo $": "99"}]))
        async with db_session_factory() as session:
            await upsert_first_deposit_rows(session, build_first_deposit_rows(
                parse_app_first_deposit_dataframe([base]), date(2026, 11, 2)))
            await session.commit()

            async def fail_load(session_, rows):
                # A separate session observes staging only after its commit.
                async with db_session_factory() as observer:
                    staged = (await observer.scalars(select(StgAdsRaw).where(
                        StgAdsRaw.run_id == "failed-load"))).all()
                    assert len(staged) == 1
                    assert staged[0].source == "app_first_deposit"
                raise RuntimeError("synthetic load failure")

            monkeypatch.setattr(app_first_deposit, "upsert_first_deposit_rows", fail_load)
            with pytest.raises(HTTPException) as exc:
                await pipeline.app_first_deposit(
                    session, date(2026, 11, 1), date(2026, 11, 1), "manual", "failed-load")
            assert exc.value.status_code == 500
            assert exc.value.detail == "App first deposit error: synthetic load failure"
        async with db_session_factory() as observer:
            rows = (await observer.scalars(select(DataDepo))).all()
            assert [(row.user_id, row.first_depo) for row in rows] == [(10, 25.0)]
            assert len((await observer.scalars(select(StgAdsRaw).where(
                StgAdsRaw.run_id == "failed-load"))).all()) == 1

    asyncio.run(run_test())


def test_app_pipeline_invalid_input_and_empty_window_messages(db_session_factory):
    from types import SimpleNamespace
    from unittest.mock import AsyncMock
    from fastapi import HTTPException
    from app.db.models.external_api import StgAdsRaw
    from app.etl.pipeline_core import DateWindowPipelineRunner
    from app.etl.pipelines import GoogleSheetApi

    async def run_test():
        extractor = SimpleNamespace(fetch_app_first_deposit_records=AsyncMock(return_value=[{"id": "1"}]))
        pipeline = GoogleSheetApi.__new__(GoogleSheetApi)
        DateWindowPipelineRunner.__init__(pipeline)
        pipeline.extractor = extractor
        async with db_session_factory() as session:
            with pytest.raises(HTTPException) as invalid:
                await pipeline.app_first_deposit(
                    session, date(2026, 11, 1), date(2026, 11, 1), "manual", "invalid")
            assert invalid.value.status_code == 422
            assert invalid.value.detail == "Missing app first deposit columns: ['campaign_id', 'source_name']"
            assert len((await session.scalars(select(StgAdsRaw).where(StgAdsRaw.run_id == "invalid"))).all()) == 1

            extractor.fetch_app_first_deposit_records.return_value = []
            message = await pipeline.app_first_deposit(
                session, date(2026, 11, 1), date(2026, 11, 1), "manual")
            assert message == "No data found from source."

            extractor.fetch_app_first_deposit_records.return_value = [{
                "id": "10", "email": "test@example.com", "tgl_regis": "2026-11-02",
                "campaign_id": "123", "Status\nNew / Existing": "New",
                "First Depo $": "25", "source_name": "google"}]
            message = await pipeline.app_first_deposit(
                session, date(2026, 11, 1), date(2026, 11, 1), "manual")
            assert message == "No data found for selected date range."

            with pytest.raises(HTTPException) as invalid_window:
                await pipeline.app_first_deposit(
                    session, date(2026, 11, 2), date(2026, 11, 1), "manual")
            assert invalid_window.value.status_code == 400
            assert invalid_window.value.detail == "start_date cannot be greater than end_date."

    asyncio.run(run_test())


def test_deposit_load_crosses_chunk_boundary_and_preserves_campaigns(db_session_factory):
    from app.db.models.external_api import Campaign
    from app.etl.load import _iter_row_chunks, build_first_deposit_rows
    from app.etl.transform import parse_app_first_deposit_dataframe

    async def run_test():
        raw = [{"id": str(i), "email": "test@example.com", "tgl_regis": "2026-11-01",
                "campaign_id": "existing" if i == 1 else "new-campaign",
                "Status\nNew / Existing": "New", "First Depo $": "25", "source_name": "google"}
               for i in range(1, 102)]
        raw.append({**raw[1], "First Depo $": "99"})
        rows = build_first_deposit_rows(parse_app_first_deposit_dataframe(raw), date(2026, 11, 2))
        chunks = list(_iter_row_chunks(rows, len(rows[0])))
        assert len(chunks) > 1
        assert all(len(chunk) * len(rows[0]) <= 949 for chunk in chunks)
        async with db_session_factory() as session:
            session.add(Campaign(campaign_id="existing", campaign_name="Original campaign",
                                 ad_source="google", ad_type="user_acquisition",
                                 created_at=datetime(2026, 11, 1)))
            await session.commit()
            await upsert_first_deposit_rows(session, rows)
            await session.commit()
            assert len((await session.scalars(select(DataDepo))).all()) == 101
            assert (await session.scalar(select(DataDepo.first_depo).where(DataDepo.user_id == 2))) == 99
            campaigns = {r.campaign_id: r.campaign_name for r in (await session.scalars(select(Campaign))).all()}
            assert campaigns["existing"] == "Original campaign"
            assert campaigns["new-campaign"] == "Unknown Campaign new-campaign"

    asyncio.run(run_test())


def test_deposit_load_rolls_back_after_first_chunk(db_session_factory, monkeypatch):
    from app.db.models.external_api import Campaign
    from app.etl.load import build_first_deposit_rows
    from app.etl.transform import parse_app_first_deposit_dataframe

    async def run_test():
        raw = [{"id": str(i), "email": "test@example.com", "tgl_regis": "2026-11-01",
                "campaign_id": "rollback-campaign", "Status\nNew / Existing": "New",
                "First Depo $": "25", "source_name": "google"} for i in range(1, 102)]
        rows = build_first_deposit_rows(parse_app_first_deposit_dataframe(raw), date(2026, 11, 2))
        async with db_session_factory() as session:
            original_execute = session.execute
            inserts = 0

            async def fail_second_chunk(statement, *args, **kwargs):
                nonlocal inserts
                if getattr(getattr(statement, "table", None), "name", None) == "data_depo":
                    inserts += 1
                    if inserts == 2:
                        raise RuntimeError("synthetic second-chunk failure")
                return await original_execute(statement, *args, **kwargs)

            monkeypatch.setattr(session, "execute", fail_second_chunk)
            with pytest.raises(RuntimeError, match="second-chunk failure"):
                await upsert_first_deposit_rows(session, rows)
            assert inserts == 2
            await session.rollback()
        async with db_session_factory() as observer:
            assert (await observer.scalars(select(DataDepo))).all() == []
            assert (await observer.scalars(select(Campaign))).all() == []

    asyncio.run(run_test())
