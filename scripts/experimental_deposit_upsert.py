"""Isolated executemany candidate for the first-deposit loader; not used by the app."""

from sqlalchemy.dialects.sqlite import insert

from app.db.models.external_api import DataDepo
from app.etl.load import _ensure_campaign_rows_for_deposits, _iter_row_chunks, upsert_first_deposit_rows


async def upsert_deposits_experimental(session, rows):
    return await _upsert(session, rows, savepoints=False)


async def upsert_deposits_with_savepoints(session, rows):
    """Experimental only: SQLite may commit on savepoint release; unsafe."""
    return await _upsert(session, rows, savepoints=True)


async def _upsert(session, rows, *, savepoints):
    if not rows:
        return
    # Keep the original SQLAlchemy behavior for non-uniform dictionaries, whose
    # missing/extra keys are handled differently by bulk executemany.
    keys = rows[0].keys()
    if any(row.keys() != keys for row in rows[1:]):
        return await upsert_first_deposit_rows(session, rows)
    await _ensure_campaign_rows_for_deposits(
        session=session, campaign_ids={str(row["campaign_id"]).strip() or "-" for row in rows},
    )
    statement = insert(DataDepo)
    fields = ("fullname", "email", "phone", "user_status", "tag", "protection", "assign_date",
              "analyst", "first_depo_date", "first_depo", "time_to_closing", "nmi", "lot",
              "cabang", "pool", "pull_date")
    statement = statement.on_conflict_do_update(
        index_elements=["user_id", "tanggal_regis", "campaign_id"],
        set_={field: getattr(statement.excluded, field) for field in fields},
    )
    for chunk in _iter_row_chunks(rows, len(rows[0])):
        if savepoints:
            async with session.begin_nested():
                await session.execute(statement, chunk, execution_options={"render_nulls": True})
        else:
            await session.execute(statement, chunk, execution_options={"render_nulls": True})
