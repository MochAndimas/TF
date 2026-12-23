"""Verify representative legacy SQLite upgrades using synthetic records."""

import asyncio

from sqlalchemy import text
from sqlalchemy.ext.asyncio import create_async_engine

import app.db.models  # noqa: F401
from app.db.base import SqliteBase
from app.db.bootstrap import SCHEMA_MIGRATIONS, apply_schema_migrations
from app.db.models.external_api import AllDepo, FirstDepo


def test_legacy_aggregate_schema_upgrade_preserves_data(tmp_path):
    async def scenario():
        engine = create_async_engine(f"sqlite+aiosqlite:///{(tmp_path / 'legacy.db').as_posix()}")
        try:
            async with engine.begin() as connection:
                await connection.run_sync(SqliteBase.metadata.create_all)
                await connection.execute(text("DROP TABLE all_subscription"))
                await connection.execute(text("""
                    CREATE TABLE all_subscription (
                        date DATE NOT NULL PRIMARY KEY,
                        total_subscription_qty INTEGER NOT NULL,
                        total_subscription_amount FLOAT NOT NULL,
                        new_subscription_qty INTEGER NOT NULL,
                        new_subscription_amount FLOAT NOT NULL,
                        total_subscribers INTEGER NOT NULL,
                        new_subscribers INTEGER NOT NULL,
                        pull_date DATE NOT NULL
                    )
                """))
                await connection.execute(text("""
                    INSERT INTO all_subscription VALUES
                    ('2026-09-01', 12, 120.5, 3, 30.5, 8, 2, '2026-09-02')
                """))

                # The earlier ALL DEPO table also held every FIRST DEPO metric.
                await connection.execute(text("DROP TABLE all_depo"))
                all_fields = [c.name for c in AllDepo.__table__.columns if c.name not in {"date", "pull_date"}]
                first_fields = [c.name for c in FirstDepo.__table__.columns if c.name not in {"date", "pull_date"}]
                legacy_fields = all_fields + first_fields
                assert len(set(legacy_fields)) == len(legacy_fields)
                declarations = ", ".join(f'"{name}" NUMERIC NOT NULL' for name in legacy_fields)
                await connection.execute(text(
                    f"CREATE TABLE all_depo (date DATE PRIMARY KEY, {declarations}, pull_date DATE NOT NULL)"
                ))
                names = ", ".join(f'"{name}"' for name in legacy_fields)
                values = ", ".join(str(i) for i in range(1, len(legacy_fields) + 1))
                await connection.execute(text(
                    f"INSERT INTO all_depo (date, {names}, pull_date) "
                    f"VALUES ('2026-09-01', {values}, '2026-09-02')"
                ))
                historical = [entry for entry in SCHEMA_MIGRATIONS if entry[0] < "20261001"]
                for migration_id, description, _handler in historical:
                    await connection.execute(text(
                        "INSERT INTO schema_migration (migration_id, description, applied_at) "
                        "VALUES (:id, :description, '2026-09-30 12:00:00')"
                    ), {"id": migration_id, "description": description})

            async with engine.begin() as connection:
                applied = await apply_schema_migrations(connection)
                assert applied == [entry[0] for entry in SCHEMA_MIGRATIONS if entry[0] >= "20261001"]
                assert await apply_schema_migrations(connection) == []
                subscription_columns = {row[1] for row in (await connection.execute(
                    text("PRAGMA table_info('all_subscription')"))).all()}
                assert "unique_subscribers" in subscription_columns
                assert "total_subscribers" not in subscription_columns and "new_subscribers" not in subscription_columns
                subscription = (await connection.execute(text(
                    "SELECT total_subscription_qty, total_subscription_amount, unique_subscribers FROM all_subscription"
                ))).one()
                assert tuple(subscription) == (12, 120.5, 8)
                all_columns = {row[1] for row in (await connection.execute(text("PRAGMA table_info('all_depo')"))).all()}
                assert set(first_fields).isdisjoint(all_columns)
                assert set(all_fields).issubset(all_columns)
                moved = (await connection.execute(text("SELECT * FROM first_depo"))).mappings().one()
                for field in first_fields:
                    assert moved[field] == legacy_fields.index(field) + 1
                retained = (await connection.execute(text("SELECT * FROM all_depo"))).mappings().one()
                for field in all_fields:
                    assert retained[field] == legacy_fields.index(field) + 1
                assert (await connection.scalar(text("PRAGMA integrity_check"))) == "ok"
        finally:
            await engine.dispose()

    asyncio.run(scenario())
