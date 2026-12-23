"""Preserve legacy deposit loader patch points after module separation."""

import asyncio
from datetime import date
from unittest.mock import AsyncMock, Mock, patch

import pytest

from app.etl import load


@pytest.mark.parametrize("name,rows", [
    ("upsert_first_deposit_rows", [{"user_id": 1, "tanggal_regis": date(2026, 11, 1), "campaign_id": " campaign "}]),
    ("upsert_first_deposit_ba_rows", [{"user_id": 1, "tanggal_regis": date(2026, 11, 1), "campaign_id": " campaign "}]),
    ("upsert_ms_deposit_rows", [{"email": "synthetic@example.invalid", "last_activity": date(2026, 11, 1),
                                "campaign_id": " campaign ", "tag": "test"}]),
])
def test_legacy_patch_and_chunk_hooks_remain_effective(name, rows):
    session = AsyncMock()
    ensure = AsyncMock()
    chunks = Mock(wraps=load._iter_row_chunks)
    with patch.object(load, "_ensure_campaign_rows_for_deposits", ensure), \
         patch.object(load, "_iter_row_chunks", chunks):
        asyncio.run(getattr(load, name)(session, rows))
    ensure.assert_awaited_once_with(session=session, campaign_ids={"campaign"})
    chunks.assert_called_once_with(rows, len(rows[0]))
    session.execute.assert_awaited_once()


@pytest.mark.parametrize("name", ["upsert_first_deposit_rows", "upsert_first_deposit_ba_rows", "upsert_ms_deposit_rows"])
def test_empty_deposit_upsert_skips_hooks(name):
    session = AsyncMock()
    with patch.object(load, "_ensure_campaign_rows_for_deposits", new_callable=AsyncMock) as ensure:
        asyncio.run(getattr(load, name)(session, []))
    ensure.assert_not_awaited()
    session.execute.assert_not_awaited()
