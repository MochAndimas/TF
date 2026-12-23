"""Verify aggregate upserts with temporary SQLite and synthetic rows."""

import asyncio
from datetime import date, timedelta

import pytest
from sqlalchemy import select
from sqlalchemy.ext.asyncio import async_sessionmaker, create_async_engine

from app.db.models.external_api import AllDepo, AllSubscription, FirstDepo, FirstSubs
from app.etl.load import (
    upsert_all_depo_rows,
    upsert_all_subscription_rows,
    upsert_first_depo_rows,
    upsert_first_subs_rows,
)


@pytest.mark.parametrize("model,upsert", [
    (AllDepo, upsert_all_depo_rows),
    (FirstDepo, upsert_first_depo_rows),
    (AllSubscription, upsert_all_subscription_rows),
    (FirstSubs, upsert_first_subs_rows),
])
def test_aggregate_upsert_conflicts_chunks_and_rollback(tmp_path, model, upsert):
    async def scenario():
        engine = create_async_engine(f"sqlite+aiosqlite:///{(tmp_path / 'aggregate.db').as_posix()}")
        try:
            async with engine.begin() as connection:
                await connection.run_sync(model.__table__.create)
            factory = async_sessionmaker(engine, expire_on_commit=False)
            start = date(2026, 1, 1)
            numeric = {column.name: 1 for column in model.__table__.columns
                       if column.name not in {"date", "pull_date"}}
            rows = [{**numeric, "date": start + timedelta(days=i), "pull_date": start}
                    for i in range(200)]
            metric = next(iter(numeric))
            async with factory() as session:
                await upsert(session, [])
                await upsert(session, rows)
                await session.commit()
                await upsert(session, [{**rows[0], metric: 7}])
                await session.commit()
                records = (await session.scalars(select(model).order_by(model.date))).all()
                assert len(records) == 200 and getattr(records[0], metric) == 7
                assert getattr(records[1], metric) == 1
                await upsert(session, [{**rows[0], metric: 9}])
                await session.rollback()
            async with factory() as observer:
                first = await observer.scalar(select(model).where(model.date == start))
                assert getattr(first, metric) == 7
        finally:
            await engine.dispose()

    asyncio.run(scenario())
