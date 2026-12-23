"""Assemble the management register response from source reads."""

from __future__ import annotations

from datetime import date
from types import ModuleType

from sqlalchemy.ext.asyncio import AsyncSession

from app.api.v1.functions import management_register_repository as repository


async def build_management_register_payload(
    session: AsyncSession, start_date: date, end_date: date, *, facade: ModuleType
) -> dict:
    # Resolve existing facade globals at use time to retain its patch points.
    facade.validate_date_range(start_date, end_date)
    previous_start, previous_end = facade.previous_period_range(start_date, end_date)
    adjust_result = await repository.read_adjust_counts(
        session, start_date, end_date, previous_start, previous_end, facade
    )
    adjust_current, adjust_previous = adjust_result.one()
    payload = {
        "previous_period": {
            "start_date": previous_start.isoformat(),
            "end_date": previous_end.isoformat(),
        }
    }
    previous_totals = {}
    for total_key, growth_key, date_column, count_column in (
        (
            "total_register",
            "growth_percentage",
            facade.FirstDepo.date,
            facade.FirstDepo.register_qty,
        ),
        (
            "ads_register",
            "ads_growth_percentage",
            facade.DailyRegister.date,
            facade.DailyRegister.total_regis,
        ),
    ):
        current_range = date_column.between(start_date, end_date)
        previous_range = date_column.between(previous_start, previous_end)
        result = await repository.read_register_sums(
            session, current_range, previous_range, count_column, facade
        )
        current, previous = result.one()
        if total_key == "ads_register":
            if adjust_current:
                current = (current or 0) + adjust_current
            if adjust_previous:
                previous = (previous or 0) + adjust_previous
        payload[total_key] = current
        previous_totals[total_key] = previous
        payload[growth_key] = (
            facade.growth_percentage(current, previous)
            if current is not None and previous is not None
            else None
        )
    current_range = facade.DataSocmed.tgl_regis.between(start_date, end_date)
    previous_range = facade.DataSocmed.tgl_regis.between(previous_start, previous_end)
    has_deposit = facade.DataSocmed.first_depo > 0
    deposit_amount = facade.func.coalesce(facade.DataSocmed.first_depo, 0)
    result = await repository.read_socmed_totals(
        session, current_range, previous_range, has_deposit, deposit_amount, facade
    )
    (
        current,
        previous,
        current_deposit_qty,
        previous_deposit_qty,
        current_deposit_usd,
        previous_deposit_usd,
    ) = result.one()
    payload["socmed_register"] = current or None
    payload["socmed_growth_percentage"] = (
        facade.growth_percentage(current, previous) if current and previous else None
    )
    socmed_current = facade._usd_first_deposit_metrics(current_deposit_qty, current_deposit_usd)
    socmed_previous = facade._usd_first_deposit_metrics(previous_deposit_qty, previous_deposit_usd)
    payload["socmed_first_deposit"] = facade._deposit_with_growth(socmed_current, socmed_previous)
    socmed_daily = await repository.read_socmed_daily(
        session, current_range, has_deposit, deposit_amount, facade
    )
    socmed_by_day = {
        day: facade._usd_first_deposit_metrics(qty, usd) for day, qty, usd in socmed_daily
    }
    total_register = payload["total_register"]
    previous_total_register = previous_totals["total_register"]
    organic = (
        total_register - (payload["ads_register"] or 0) - current
        if total_register is not None
        else None
    )
    previous_organic = (
        previous_total_register - (previous_totals["ads_register"] or 0) - previous
        if previous_total_register is not None
        else None
    )
    payload["organic_register"] = organic
    payload["organic_growth_percentage"] = (
        facade.growth_percentage(organic, previous_organic)
        if organic is not None and previous_organic is not None
        else None
    )
    current_range = facade.FirstDepo.date.between(start_date, end_date)
    previous_range = facade.FirstDepo.date.between(previous_start, previous_end)
    daily_deposits = await repository.read_first_deposits(
        session, current_range, previous_range, facade
    )
    current_days, previous_days = ([], [])
    for row in daily_deposits:
        if start_date <= row.date <= end_date:
            current_days.append(row)
        if previous_start <= row.date <= previous_end:
            previous_days.append(row)
    payload["daily_register"] = [
        {"date": row.date.isoformat(), "total_register": row.register_qty} for row in current_days
    ]
    total_current = facade._first_deposit_metrics(current_days)
    total_previous = facade._first_deposit_metrics(previous_days)
    payload["first_deposit"] = facade._deposit_with_growth(total_current, total_previous)
    payload["register_to_first_deposit"] = facade._deposit_with_growth(
        {"rate": facade._register_to_deposit_rate(total_current["qty"], total_register)},
        {"rate": facade._register_to_deposit_rate(total_previous["qty"], previous_total_register)},
    )
    current_ads, previous_ads = ([], [])
    for row in await repository.read_ads_deposits(
        session, start_date, end_date, previous_start, previous_end, facade
    ):
        if start_date <= row.tanggal_regis <= end_date:
            current_ads.append(row)
        if previous_start <= row.tanggal_regis <= previous_end:
            previous_ads.append(row)
    ads_current = facade._ads_first_deposit_metrics(current_ads)
    ads_previous = facade._ads_first_deposit_metrics(previous_ads)
    payload["ads_first_deposit"] = facade._deposit_with_growth(ads_current, ads_previous)
    payload["organic_first_deposit"] = facade._deposit_with_growth(
        facade._organic_first_deposit_metrics(total_current, ads_current, socmed_current),
        facade._organic_first_deposit_metrics(total_previous, ads_previous, socmed_previous),
    )
    ads_rows_by_day = facade.defaultdict(list)
    for row in current_ads:
        ads_rows_by_day[row.tanggal_regis].append(row)
    ads_by_day = {
        day: facade._ads_first_deposit_metrics(rows) for day, rows in ads_rows_by_day.items()
    }
    total_by_day = {row.date: facade._first_deposit_metrics([row]) for row in current_days}
    organic_by_day = {
        day: facade._organic_first_deposit_metrics(
            total, ads_by_day.get(day, {}), socmed_by_day.get(day, {})
        )
        for day, total in total_by_day.items()
    }
    payload["daily_first_deposit"] = {
        category: [
            {"date": day.isoformat(), "amount": metrics["amount"], "qty": metrics["qty"]}
            for day, metrics in sorted(by_day.items())
        ]
        for category, by_day in (
            ("Total", total_by_day),
            ("Ads", ads_by_day),
            ("Socmed", socmed_by_day),
            ("Organic", organic_by_day),
        )
    }
    revenue_rows = {}
    for key, day, qty, amount in (
        (
            "first_subscription",
            facade.FirstSubs.date,
            facade.FirstSubs.first_subscription_qty,
            facade.FirstSubs.first_subscription_amount,
        ),
        (
            "all_deposit",
            facade.AllDepo.date,
            facade.AllDepo.total_deposit_qty,
            facade.AllDepo.total_deposit_amount,
        ),
        (
            "all_subscription",
            facade.AllSubscription.date,
            facade.AllSubscription.total_subscription_qty,
            facade.AllSubscription.total_subscription_amount,
        ),
    ):
        rows = await repository.read_revenue_rows(
            session, day, qty, amount, start_date, end_date, previous_start, previous_end, facade
        )
        current_rows, previous_rows = ([], [])
        for row in rows.mappings():
            if start_date <= row["date"] <= end_date:
                current_rows.append(row)
            if previous_start <= row["date"] <= previous_end:
                previous_rows.append(row)
        if key != "first_subscription":
            revenue_rows[key] = list(
                {row["date"]: row for row in current_rows + previous_rows}.values()
            )
        current_metrics = facade._summarize_daily_amount_qty(current_rows)
        previous_metrics = facade._summarize_daily_amount_qty(previous_rows)
        payload[key] = facade._deposit_with_growth(current_metrics, previous_metrics)
        if key == "all_deposit":
            payload["topup"] = facade._deposit_with_growth(
                facade._topup_metrics(current_metrics, total_current),
                facade._topup_metrics(previous_metrics, total_previous),
            )
            all_by_day = {row["date"]: row for row in current_rows}
            payload["daily_topup"] = [
                {
                    "date": day.isoformat(),
                    **facade._topup_metrics(all_by_day.get(day, {}), total_by_day.get(day, {})),
                }
                for day in sorted(all_by_day.keys() | total_by_day.keys())
            ]
        payload[f"daily_{key}"] = [
            {"date": row["date"].isoformat(), "amount": row["amount"], "qty": row["qty"]}
            for row in current_rows
        ]
    payload["cost_to_revenue"] = await facade.fetch_management_cost(
        session,
        (start_date, end_date),
        (previous_start, previous_end),
        revenue_rows["all_deposit"],
        revenue_rows["all_subscription"],
    )
    return payload
