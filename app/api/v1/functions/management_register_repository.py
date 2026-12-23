"""Read source rows for the management register payload."""


async def read_adjust_counts(session, start_date, end_date, previous_start, previous_end, facade):
    model, func, select, distinct, case = (
        facade.AdjustRegister,
        facade.func,
        facade.select,
        facade.distinct,
        facade.case,
    )
    current_range = model.date.between(start_date, end_date)
    previous_range = model.date.between(previous_start, previous_end)
    source = func.nullif(func.lower(func.trim(model.source_name)), "")
    user = func.nullif(func.trim(model.tf_id), "")
    return await session.execute(
        select(
            func.count(distinct(case((current_range, user)))),
            func.count(distinct(case((previous_range, user)))),
        ).where(current_range | previous_range, source != "organic")
    )


async def read_register_sums(session, current_range, previous_range, count_column, facade):
    func, select, case = (facade.func, facade.select, facade.case)
    return await session.execute(
        select(
            func.sum(case((current_range, count_column))),
            func.sum(case((previous_range, count_column))),
        ).where(current_range | previous_range)
    )


async def read_socmed_totals(
    session, current_range, previous_range, has_deposit, deposit_amount, facade
):
    model, func, select, distinct, case = (
        facade.DataSocmed,
        facade.func,
        facade.select,
        facade.distinct,
        facade.case,
    )
    return await session.execute(
        select(
            func.count(distinct(case((current_range, model.id)))),
            func.count(distinct(case((previous_range, model.id)))),
            func.count(distinct(case((current_range & has_deposit, model.id)))),
            func.count(distinct(case((previous_range & has_deposit, model.id)))),
            func.sum(case((current_range, deposit_amount))),
            func.sum(case((previous_range, deposit_amount))),
        ).where(current_range | previous_range)
    )


async def read_socmed_daily(session, current_range, has_deposit, deposit_amount, facade):
    model, func, select, distinct, case = (
        facade.DataSocmed,
        facade.func,
        facade.select,
        facade.distinct,
        facade.case,
    )
    return await session.execute(
        select(
            model.tgl_regis,
            func.count(distinct(case((has_deposit, model.id)))),
            func.sum(deposit_amount),
        )
        .where(current_range)
        .group_by(model.tgl_regis)
    )


async def read_first_deposits(session, current_range, previous_range, facade):
    model, select = facade.FirstDepo, facade.select
    return await session.execute(
        select(model.date, model.register_qty, model.first_deposit_qty, model.first_deposit_amount)
        .where(current_range | previous_range)
        .order_by(model.date)
    )


async def read_ads_deposits(session, start_date, end_date, previous_start, previous_end, facade):
    select, union = facade.select, facade.union
    ads_deposits = union(
        *(
            select(
                model.user_id, model.tanggal_regis, model.first_depo_date, model.first_depo
            ).where(
                model.tanggal_regis.between(start_date, end_date)
                | model.tanggal_regis.between(previous_start, previous_end),
                model.first_depo > 0,
            )
            for model in (facade.DataDepo, facade.DataDepoBa)
        )
    )
    return await session.execute(ads_deposits)


async def read_revenue_rows(
    session, day, qty, amount, start_date, end_date, previous_start, previous_end, facade
):
    select = facade.select
    return await session.execute(
        select(day.label("date"), qty.label("qty"), amount.label("amount"))
        .where(day.between(start_date, end_date) | day.between(previous_start, previous_end))
        .order_by(day)
    )
