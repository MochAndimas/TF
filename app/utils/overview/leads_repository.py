"""Database reads for Overview leads acquisition."""

from datetime import date

import pandas as pd
from sqlalchemy import func, select

from app.db.models.external_api import Campaign, DailyRegister, DataDepo, DataMsDeposit


class OverviewLeadsRepository:
    """Read source rows using the service session."""

    async def _read_one_source_ads_ua(self, model, source_key: str, from_date: date, to_date: date, ad_type: str = "user_acquisition") -> pd.DataFrame:
        query = (
            select(
                model.date.label("date"),
                model.campaign_id.label("campaign_id"),
                func.sum(model.cost).label("cost"),
                func.sum(model.impressions).label("impressions"),
                func.sum(model.clicks).label("clicks"),
            )
            .join(model.campaign)
            .where(func.date(model.date).between(from_date, to_date), Campaign.ad_type == ad_type)
            .group_by(model.date, model.campaign_id)
            .order_by(model.date.asc())
        )
        result = await self.session.execute(query)
        rows = result.fetchall()
        if not rows:
            return pd.DataFrame(columns=["date", "cost", "impressions", "clicks", "leads", "source"])
        dataframe = pd.DataFrame(rows)
        dataframe["date"] = pd.to_datetime(dataframe["date"]).dt.date
        dataframe = await self._attach_register_leads(dataframe, from_date, to_date)
        grouped = dataframe.groupby("date", as_index=False)[["cost", "impressions", "clicks", "leads"]].sum()
        for column in ("cost", "impressions", "clicks", "leads"):
            grouped[column] = pd.to_numeric(grouped[column], errors="coerce").fillna(0)
        grouped["source"] = source_key
        return grouped

    async def _read_daily_register_db(self, from_date: date, to_date: date) -> pd.DataFrame:
        query = (
            select(
                DailyRegister.date.label("date"),
                DailyRegister.campaign_id.label("campaign_id"),
                func.sum(DailyRegister.total_regis).label("leads"),
            )
            .where(DailyRegister.date.between(from_date, to_date))
            .group_by(DailyRegister.date, DailyRegister.campaign_id)
        )
        result = await self.session.execute(query)
        rows = result.fetchall()
        if not rows:
            return pd.DataFrame(columns=["date", "campaign_id", "leads"])
        dataframe = pd.DataFrame(rows)
        dataframe["date"] = pd.to_datetime(dataframe["date"]).dt.date
        dataframe["campaign_id"] = dataframe["campaign_id"].astype(str)
        dataframe["leads"] = pd.to_numeric(dataframe["leads"], errors="coerce").fillna(0)
        return dataframe

    async def _read_first_deposit_revenue_with_range(self, from_date: date, to_date: date, ad_type: str) -> pd.DataFrame:
        query = (
            select(DataDepo.tanggal_regis.label("date"), func.sum(DataDepo.first_depo).label("revenue"))
            .join(DataDepo.campaign)
            .where(DataDepo.tanggal_regis.between(from_date, to_date), Campaign.ad_type == ad_type, DataDepo.first_depo.is_not(None), DataDepo.first_depo > 0)
            .group_by(DataDepo.tanggal_regis)
            .order_by(DataDepo.tanggal_regis.asc())
        )
        result = await self.session.execute(query)
        rows = result.fetchall()
        if not rows:
            return pd.DataFrame(columns=["date", "revenue"])
        dataframe = pd.DataFrame(rows)
        dataframe["date"] = pd.to_datetime(dataframe["date"]).dt.date
        dataframe["revenue"] = pd.to_numeric(dataframe["revenue"], errors="coerce").fillna(0.0)
        return dataframe

    async def _read_remarketing_revenue_with_range(self, from_date: date, to_date: date) -> pd.DataFrame:
        query = (
            select(DataMsDeposit.last_activity.label("date"), func.sum(DataMsDeposit.last_depo_amount).label("revenue"))
            .join(DataMsDeposit.campaign)
            .where(DataMsDeposit.last_activity.between(from_date, to_date), DataMsDeposit.last_depo.between(from_date, to_date), DataMsDeposit.last_depo_amount.is_not(None), DataMsDeposit.last_depo_amount > 0)
            .group_by(DataMsDeposit.last_activity)
            .order_by(DataMsDeposit.last_activity.asc())
        )
        result = await self.session.execute(query)
        rows = result.fetchall()
        if not rows:
            return pd.DataFrame(columns=["date", "revenue"])
        dataframe = pd.DataFrame(rows)
        dataframe["date"] = pd.to_datetime(dataframe["date"]).dt.date
        dataframe["revenue"] = pd.to_numeric(dataframe["revenue"], errors="coerce").fillna(0.0)
        return dataframe
