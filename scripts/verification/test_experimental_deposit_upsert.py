"""Compare the isolated executemany candidate with the current deposit loader."""

import asyncio
from datetime import date, datetime

import pytest
from sqlalchemy import select, text
from sqlalchemy.exc import IntegrityError
from sqlalchemy.ext.asyncio import async_sessionmaker, create_async_engine

import app.db.models  # noqa: F401
from app.db.base import SqliteBase
from app.db.models.external_api import Campaign, DataDepo
from app.etl.load import build_first_deposit_rows, upsert_first_deposit_rows
from app.etl.transform import parse_app_first_deposit_dataframe
from scripts.experimental_deposit_upsert import upsert_deposits_experimental, upsert_deposits_with_savepoints


def sample_rows():
    raw = [{"id": str(i), "email": f"test{i}@example.com", "tgl_regis": "2026-11-01",
            "campaign_id": "existing" if i == 1 else "new", "Status\nNew / Existing": "New",
            "First Depo $": "25", "source_name": "google"} for i in range(1, 102)]
    raw.append({**raw[1], "First Depo $": "99", "email": "updated@example.com"})
    return build_first_deposit_rows(parse_app_first_deposit_dataframe(raw), date(2026, 11, 2))


async def factory_for(path):
    engine = create_async_engine(f"sqlite+aiosqlite:///{path.as_posix()}")
    async with engine.begin() as connection:
        await connection.run_sync(SqliteBase.metadata.create_all)
    return engine, async_sessionmaker(engine, expire_on_commit=False)


def test_candidate_matches_current_rows_campaigns_and_repeat(tmp_path):
    async def scenario():
        snapshots = []
        for name, loader in (("current", upsert_first_deposit_rows),
                             ("candidate", upsert_deposits_experimental)):
            engine, factory = await factory_for(tmp_path / f"{name}.sqlite")
            try:
                async with factory() as session:
                    session.add(Campaign(campaign_id="existing", campaign_name="Original",
                                         ad_source="google", ad_type="user_acquisition",
                                         created_at=datetime(2026, 11, 1)))
                    await session.commit()
                    for _ in range(2):
                        await loader(session, sample_rows())
                        await session.commit()
                    deposits = (await session.scalars(select(DataDepo).order_by(DataDepo.user_id))).all()
                    columns = [column.key for column in DataDepo.__table__.columns]
                    data = [{key: getattr(row, key) for key in columns} for row in deposits]
                    campaigns = (await session.scalars(select(Campaign).order_by(Campaign.campaign_id))).all()
                    dimension = [(row.campaign_id, row.campaign_name, row.ad_source, row.ad_type) for row in campaigns]
                    assert len(data) == 101
                    assert data[1]["first_depo"] == 99
                    assert dimension == [("existing", "Original", "google", "user_acquisition"),
                                         ("new", "Unknown Campaign new", "unknown", "unknown")]
                    snapshots.append((data, dimension))
            finally:
                await engine.dispose()
        assert snapshots[0] == snapshots[1]

    asyncio.run(scenario())


@pytest.mark.parametrize("loader", [upsert_first_deposit_rows, upsert_deposits_experimental])
def test_rollback_after_first_chunk_for_both_loaders(tmp_path, monkeypatch, loader):
    async def scenario():
        engine, factory = await factory_for(tmp_path / "rollback.sqlite")
        try:
            async with factory() as session:
                original = session.execute
                deposit_inserts = 0

                async def fail_second(statement, *args, **kwargs):
                    nonlocal deposit_inserts
                    if getattr(getattr(statement, "table", None), "name", None) == "data_depo":
                        deposit_inserts += 1
                        if deposit_inserts == 2:
                            raise RuntimeError("synthetic failure")
                    return await original(statement, *args, **kwargs)

                monkeypatch.setattr(session, "execute", fail_second)
                with pytest.raises(RuntimeError, match="synthetic failure"):
                    await loader(session, sample_rows())
                assert deposit_inserts == 2
                await session.rollback()
            async with factory() as observer:
                assert (await observer.scalars(select(DataDepo))).all() == []
                assert (await observer.scalars(select(Campaign))).all() == []
        finally:
            await engine.dispose()

    asyncio.run(scenario())


def test_candidate_matches_varied_values_and_many_campaigns(tmp_path):
    async def scenario():
        raw = [{"id": str(i), "email": f"user{i}@example.com", "tgl_regis": "2026-11-01",
                "campaign_id": f"campaign-{i}", "Status\nNew / Existing": "New",
                "First Depo $": str(i + 0.25), "source_name": "google",
                "fullname": "Nama 日本語 " + "x" * 500,
                "phone": "" if i % 2 else "+6200000", "Assign Date": "2026-10-01" if i % 2 else "",
                "Analyst": "3" if i % 2 else "", "NMI": "7.5" if i % 2 else "",
                "Lot": "2.5" if i % 2 else "", "Cabang": "Jakarta", "Pool": i % 2}
               for i in range(1, 121)]
        rows = build_first_deposit_rows(parse_app_first_deposit_dataframe(raw), date(2026, 11, 2))
        results = []
        for name, loader in (("current", upsert_first_deposit_rows),
                             ("candidate", upsert_deposits_experimental)):
            engine, factory = await factory_for(tmp_path / f"varied-{name}.sqlite")
            try:
                async with factory() as session:
                    await session.execute(text("PRAGMA foreign_keys=ON"))
                    await loader(session, [])
                    await loader(session, rows)
                    updated = [{**rows[0], "fullname": None, "phone": "", "first_depo": 999.5}]
                    await loader(session, updated)
                    await session.commit()
                    objects = (await session.scalars(select(DataDepo).order_by(DataDepo.user_id))).all()
                    columns = [column.key for column in DataDepo.__table__.columns]
                    deposits = [tuple(getattr(row, key) for key in columns) for row in objects]
                    campaigns = (await session.scalars(select(Campaign).order_by(Campaign.campaign_id))).all()
                    dimensions = [(r.campaign_id, r.campaign_name, r.ad_source, r.ad_type) for r in campaigns]
                    assert len(deposits) == len(dimensions) == 120
                    assert objects[0].fullname is None and objects[0].first_depo == 999.5
                    results.append((deposits, dimensions))
            finally:
                await engine.dispose()
        assert results[0] == results[1]

    asyncio.run(scenario())


@pytest.mark.parametrize("loader", [upsert_first_deposit_rows, upsert_deposits_experimental])
def test_constraint_failure_rolls_back_transaction(tmp_path, loader):
    async def scenario():
        engine, factory = await factory_for(tmp_path / "constraint.sqlite")
        try:
            async with factory() as session:
                rows = sample_rows()[:2]
                rows[1] = {**rows[1], "tanggal_regis": None}
                with pytest.raises(IntegrityError) as error:
                    await loader(session, rows)
                assert "NOT NULL constraint failed" in str(error.value)
                await session.rollback()
            async with factory() as session:
                assert (await session.scalars(select(DataDepo))).all() == []
                assert (await session.scalars(select(Campaign))).all() == []
        finally:
            await engine.dispose()

    asyncio.run(scenario())


def test_sparse_heterogeneous_rows_characterize_both_loaders(tmp_path):
    async def scenario():
        outcomes = []
        for name, loader in (("current", upsert_first_deposit_rows),
                             ("candidate", upsert_deposits_experimental)):
            engine, factory = await factory_for(tmp_path / f"sparse-{name}.sqlite")
            try:
                async with factory() as session:
                    rows = sample_rows()[:2]
                    rows[1] = {key: value for key, value in rows[1].items() if key != "phone"}
                    try:
                        await loader(session, rows)
                        await session.commit()
                        outcome = "success"
                    except Exception as error:
                        outcome = type(error).__name__
                        await session.rollback()
                    outcomes.append(outcome)
            finally:
                await engine.dispose()
        assert outcomes == ["CompileError", "CompileError"]

    asyncio.run(scenario())


def test_constraint_failure_before_rollback_characterizes_partial_writes(tmp_path):
    async def scenario():
        counts = []
        for name, loader in (("current", upsert_first_deposit_rows),
                             ("candidate", upsert_deposits_experimental),
                             ("savepoint", upsert_deposits_with_savepoints)):
            engine, factory = await factory_for(tmp_path / f"partial-{name}.sqlite")
            try:
                async with factory() as session:
                    rows = sample_rows()[:2]
                    rows[1] = {**rows[1], "tanggal_regis": None}
                    with pytest.raises(IntegrityError):
                        await loader(session, rows)
                    counts.append(len((await session.scalars(select(DataDepo))).all()))
                    await session.rollback()
            finally:
                await engine.dispose()
        assert counts == [0, 1, 0]

    asyncio.run(scenario())


@pytest.mark.parametrize("loader,expected", [(upsert_first_deposit_rows, 0),
                                             (upsert_deposits_experimental, 0),
                                             (upsert_deposits_with_savepoints, 1)])
def test_outer_rollback_with_existing_campaign_characterizes_savepoints(tmp_path, loader, expected):
    async def scenario():
        engine, factory = await factory_for(tmp_path / "outer-rollback.sqlite")
        try:
            async with factory() as session:
                session.add(Campaign(campaign_id="existing", campaign_name="Original",
                                     ad_source="google", ad_type="user_acquisition",
                                     created_at=datetime(2026, 11, 1)))
                await session.commit()
                row = {**sample_rows()[0], "campaign_id": "existing"}
                await loader(session, [row])
                await session.rollback()
            async with factory() as observer:
                assert len((await observer.scalars(select(DataDepo))).all()) == expected
        finally:
            await engine.dispose()

    asyncio.run(scenario())
