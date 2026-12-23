"""Exercise database initialization and recovery using isolated SQLite files."""

import asyncio
import logging
import sqlite3
from types import SimpleNamespace
from unittest.mock import AsyncMock, Mock

import pytest
from sqlalchemy import text

from app.db import bootstrap
from app.db.session import create_engine, create_session_factory
from app.etl import install_backfill
from app.utils import app_utils
from scripts.backup_sqlite import backup_sqlite_database
from scripts.sqlite_maintenance import backup_database
import init_db
import migrate_db


def isolated_engine(path):
    return create_engine(f"sqlite+aiosqlite:///{path.as_posix()}")


async def assert_initialized(engine):
    async with engine.connect() as connection:
        assert await connection.scalar(text("PRAGMA integrity_check")) == "ok"
        assert await connection.scalar(text("SELECT count(*) FROM schema_migration")) == len(bootstrap.SCHEMA_MIGRATIONS)
        tables = set((await connection.execute(text("SELECT name FROM sqlite_master WHERE type='table'"))).scalars())
        assert set(bootstrap.REQUIRED_TABLES).issubset(tables)


def test_explicit_init_and_backfill_are_repeatable(tmp_path, monkeypatch):
    async def scenario():
        engine = isolated_engine(tmp_path / "explicit.db")
        factory = create_session_factory(engine)
        monkeypatch.setattr(bootstrap, "sqlite_engine", engine)
        monkeypatch.setattr(install_backfill, "sqlite_async_session", factory)
        monkeypatch.setattr(init_db, "settings", SimpleNamespace(validate_runtime_constraints=lambda: None))
        monkeypatch.setattr(install_backfill, "config", lambda *args, **kwargs: "synthetic.package")
        monkeypatch.setattr(install_backfill, "load_apple_backfill_rows", lambda: [
            {"Date": "2026-11-01", "_apple_report": "downloads", "_apple_processing_date": "2026-11-02",
             "Download Type": "First-time download", "Counts": "3"},
        ])
        monkeypatch.setattr(install_backfill, "load_play_console_backfill_rows", lambda package: [
            {"Date": "2026-11-01", "Package": package, "Country": "all", "Installers": "4"},
        ])
        try:
            await init_db._run()
            await init_db._run()
            await assert_initialized(engine)
            async with engine.connect() as connection:
                assert await connection.scalar(text("SELECT count(*) FROM apple_install")) == 1
                assert await connection.scalar(text("SELECT count(*) FROM play_console_install_metrics")) == 1
                assert await connection.scalar(text("SELECT installers FROM play_console_install_metrics")) == 4
        finally:
            await engine.dispose()

    asyncio.run(scenario())


@pytest.mark.parametrize("entrypoint", ["migration", "automatic_startup"])
def test_new_database_initialization_paths(tmp_path, monkeypatch, entrypoint):
    async def scenario():
        engine = isolated_engine(tmp_path / f"{entrypoint}.db")
        monkeypatch.setattr(bootstrap, "sqlite_engine", engine)
        try:
            with pytest.raises(RuntimeError, match="Database schema is not initialized"):
                await bootstrap.verify_database_ready()
            if entrypoint == "migration":
                monkeypatch.setattr(migrate_db, "sqlite_engine", engine)
                monkeypatch.setattr(migrate_db, "settings", SimpleNamespace(validate_runtime_constraints=lambda: None))
                assert len(await migrate_db._run()) == len(bootstrap.SCHEMA_MIGRATIONS)
                assert await migrate_db._run() == []
            else:
                monkeypatch.setattr(app_utils, "settings", SimpleNamespace(AUTO_INIT_DB_ON_STARTUP=True))
                monkeypatch.setattr(app_utils, "sqlite_engine", engine)
                app = app_utils.FastApiApp.__new__(app_utils.FastApiApp)
                app.logger = logging.getLogger("synthetic")
                app._bootstrap_service = SimpleNamespace(ensure_bootstrap_superadmin=AsyncMock())
                app._request_logging = SimpleNamespace(start_worker=Mock(), stop_worker=AsyncMock())
                async with app._lifespan(None):
                    await bootstrap.verify_database_ready()
                    await assert_initialized(engine)
                app._bootstrap_service.ensure_bootstrap_superadmin.assert_awaited_once()
            await bootstrap.verify_database_ready()
            await assert_initialized(engine)
        finally:
            await engine.dispose()

    asyncio.run(scenario())


@pytest.mark.parametrize("helper", ["scheduled_backup", "verified_maintenance"])
def test_backup_and_restore_wal_snapshot(tmp_path, monkeypatch, helper):
    db_path = tmp_path / "source.db"

    async def initialize():
        engine = isolated_engine(db_path)
        monkeypatch.setattr(bootstrap, "sqlite_engine", engine)
        try:
            await bootstrap.initialize_database_schema()
            async with engine.begin() as connection:
                await connection.execute(text("CREATE TABLE synthetic_recovery (id INTEGER PRIMARY KEY, value TEXT)"))
                await connection.execute(text("INSERT INTO synthetic_recovery VALUES (1, 'before-backup')"))
        finally:
            await engine.dispose()

    asyncio.run(initialize())
    with sqlite3.connect(db_path) as source:
        source.execute("PRAGMA journal_mode=WAL")
        source.execute("UPDATE synthetic_recovery SET value='committed-in-wal' WHERE id=1")
        source.commit()
        if helper == "scheduled_backup":
            snapshot = backup_sqlite_database(db_path, tmp_path / "scheduled", keep=2)
        else:
            snapshot = backup_database(db_path, tmp_path / "maintenance")
        source.execute("UPDATE synthetic_recovery SET value='after-backup' WHERE id=1")
        source.commit()
        restored_path = tmp_path / "restored.db"
        with sqlite3.connect(snapshot) as backup, sqlite3.connect(restored_path) as restored:
            backup.backup(restored)

    with sqlite3.connect(restored_path) as restored:
        assert restored.execute("PRAGMA integrity_check").fetchone() == ("ok",)
        assert restored.execute("SELECT value FROM synthetic_recovery").fetchone() == ("committed-in-wal",)
        assert restored.execute("SELECT count(*) FROM schema_migration").fetchone()[0] == len(bootstrap.SCHEMA_MIGRATIONS)
        tables = {row[0] for row in restored.execute("SELECT name FROM sqlite_master WHERE type='table'")}
        assert set(bootstrap.REQUIRED_TABLES).issubset(tables)

    async def verify_restored_database():
        engine = isolated_engine(restored_path)
        monkeypatch.setattr(bootstrap, "sqlite_engine", engine)
        try:
            await bootstrap.verify_database_ready()
            await assert_initialized(engine)
            async with engine.connect() as connection:
                assert await connection.scalar(text("SELECT value FROM synthetic_recovery")) == "committed-in-wal"
        finally:
            await engine.dispose()

    asyncio.run(verify_restored_database())

