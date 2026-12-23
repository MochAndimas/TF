"""Deposit revenue and attribution calculations."""

from decimal import Decimal

from app.utils.overview.shared import USD_TO_IDR_RATE
from app.utils.period_comparison import growth_percentage


def _topup_metrics(total: dict, first: dict) -> dict:
    amount = qty = None
    if total.get("amount") is not None and first.get("amount") is not None:
        amount = float(Decimal(str(total["amount"])) - Decimal(str(first["amount"])))
    if total.get("qty") is not None and first.get("qty") is not None:
        qty = total["qty"] - first["qty"]
    return {"amount": amount, "qty": qty, "average": amount / qty if amount is not None and qty else None}

def _register_to_deposit_rate(deposit_qty: int | None, register_qty: int | None) -> float | None:
    return deposit_qty / register_qty if register_qty and deposit_qty is not None else None

def _deposit_with_growth(current: dict, previous: dict) -> dict:
    return {
        "metrics": current,
        "growth_percentage": {
            key: growth_percentage(value, previous[key])
            if value is not None and previous[key] is not None else None
            for key, value in current.items()
        },
    }

def _ads_first_deposit_metrics(rows) -> dict:
    qty = len({row.user_id for row in rows})
    usd = sum(Decimal(str(row.first_depo)) for row in rows) if rows else None
    return _usd_first_deposit_metrics(qty, usd)

def _usd_first_deposit_metrics(qty: int, usd: float | Decimal | None) -> dict:
    if usd is None:
        return {"amount": None, "qty": None, "average": None}
    amount = float(Decimal(str(usd)) * Decimal(str(USD_TO_IDR_RATE)))
    return {"amount": amount, "qty": qty, "average": amount / qty if qty else None}

def _first_deposit_metrics(rows) -> dict:
    return _summarize_daily_amount_qty([
        {"qty": row.first_deposit_qty, "amount": row.first_deposit_amount} for row in rows
    ])

def _summarize_daily_amount_qty(rows) -> dict:
    qty = sum(row["qty"] for row in rows) if rows else None
    amount = float(sum(Decimal(str(row["amount"])) for row in rows)) if rows else None
    return {"amount": amount, "qty": qty, "average": amount / qty if qty else None}

def _organic_first_deposit_metrics(total: dict, ads: dict, socmed: dict) -> dict:
    if total["amount"] is None or total["qty"] is None:
        return {"amount": None, "qty": None, "average": None}
    amount = total["amount"] - (ads.get("amount") or 0) - (socmed.get("amount") or 0)
    qty = total["qty"] - (ads.get("qty") or 0) - (socmed.get("qty") or 0)
    return {"amount": amount, "qty": qty, "average": amount / qty if qty > 0 else None}
