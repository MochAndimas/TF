"""Overview user-acquisition service."""

from __future__ import annotations

import asyncio
import json
from app.utils.period_comparison import previous_period_range, growth_percentage as calculate_growth

from datetime import date, timedelta

import pandas as pd
import plotly.graph_objects as go
import plotly.utils
from sqlalchemy import func, select
from sqlalchemy.ext.asyncio import AsyncSession

from app.db.models.external_api import Campaign, DailyRegister, DataDepo, DataMsDeposit, FacebookAds, GoogleAds, TikTokAds
from app.utils.overview.shared import USD_TO_IDR_RATE
from app.utils.overview.leads_repository import OverviewLeadsRepository
from app.utils.overview.leads_figures import OverviewLeadsFigures


class OverviewLeadsAcquisitionData(OverviewLeadsRepository, OverviewLeadsFigures):
    def __init__(self, session: AsyncSession, from_date: date, to_date: date) -> None:
        self.session = session
        self.from_date = from_date
        self.to_date = to_date
        self.df_ads = pd.DataFrame()
        self.df_revenue = pd.DataFrame()

    @classmethod
    async def load_data(cls, session: AsyncSession, from_date: date, to_date: date):
        instance = cls(session=session, from_date=from_date, to_date=to_date)
        await instance._fetch_data()
        return instance

    async def _fetch_data(self) -> None:
        self.df_ads = await self._read_ads_ua_with_range(self.from_date, self.to_date)
        self.df_revenue = await self._read_revenue_ua_with_range(self.from_date, self.to_date)

    @staticmethod
    def _previous_period_range(from_date: date, to_date: date) -> tuple[date, date]:
        return previous_period_range(from_date, to_date)

    @staticmethod
    def _growth_percentage(current_value: float, previous_value: float) -> float:
        return calculate_growth(current_value, previous_value)


    async def _total_register_for_range(self, from_date: date, to_date: date) -> int:
        register_df = await self._read_daily_register_db(from_date=from_date, to_date=to_date)
        if register_df.empty:
            return 0
        return int(pd.to_numeric(register_df["leads"], errors="coerce").fillna(0).sum())

    async def _attach_register_leads(self, dataframe: pd.DataFrame, from_date: date, to_date: date) -> pd.DataFrame:
        regis_df = await self._read_daily_register_db(from_date=from_date, to_date=to_date)
        if regis_df.empty:
            dataframe["leads"] = 0.0
            return dataframe
        dataframe["campaign_id"] = dataframe["campaign_id"].astype(str)
        dataframe = dataframe.merge(regis_df, on=["date", "campaign_id"], how="left")
        dataframe["leads"] = pd.to_numeric(dataframe["leads"], errors="coerce").fillna(0)
        for column in ("cost", "impressions", "clicks"):
            dataframe[column] = pd.to_numeric(dataframe[column], errors="coerce").fillna(0)
        return dataframe

    async def _read_ads_ua_with_range(self, from_date: date, to_date: date) -> pd.DataFrame:
        return await self._read_ads_by_ad_type_with_range("user_acquisition", from_date, to_date)

    async def _read_ads_by_ad_type_with_range(self, ad_type: str, from_date: date, to_date: date) -> pd.DataFrame:
        frames = [
            await self._read_one_source_ads_ua(GoogleAds, "google", from_date, to_date, ad_type=ad_type),
            await self._read_one_source_ads_ua(FacebookAds, "facebook", from_date, to_date, ad_type=ad_type),
            await self._read_one_source_ads_ua(TikTokAds, "tiktok", from_date, to_date, ad_type=ad_type),
        ]
        non_empty_frames = [frame for frame in frames if not frame.empty]
        if not non_empty_frames:
            return pd.DataFrame(columns=["date", "cost", "impressions", "clicks", "leads", "source"])
        dataframe = pd.concat(non_empty_frames, ignore_index=True)
        if dataframe.empty:
            return pd.DataFrame(columns=["date", "cost", "impressions", "clicks", "leads", "source"])
        return dataframe

    async def _read_revenue_ua_with_range(self, from_date: date, to_date: date) -> pd.DataFrame:
        return await self._read_first_deposit_revenue_with_range(from_date, to_date, ad_type="user_acquisition")


    async def _ads_for_range(self, from_date: date, to_date: date) -> pd.DataFrame:
        if from_date >= self.from_date and to_date <= self.to_date and not self.df_ads.empty:
            return self.df_ads.loc[(self.df_ads["date"] >= from_date) & (self.df_ads["date"] <= to_date)].copy()
        return await self._read_ads_ua_with_range(from_date, to_date)

    async def _revenue_for_range(self, from_date: date, to_date: date) -> pd.DataFrame:
        if from_date >= self.from_date and to_date <= self.to_date and not self.df_revenue.empty:
            return self.df_revenue.loc[(self.df_revenue["date"] >= from_date) & (self.df_revenue["date"] <= to_date)].copy()
        return await self._read_revenue_ua_with_range(from_date, to_date)

    @staticmethod
    def _daily_totals_frame(dataframe: pd.DataFrame, from_date: date, to_date: date) -> pd.DataFrame:
        timeline = pd.DataFrame({"date": pd.date_range(start=from_date, end=to_date, freq="D").date})
        if dataframe.empty:
            merged = timeline.copy()
            merged["cost"] = 0.0
            merged["impressions"] = 0
            merged["clicks"] = 0
            merged["leads"] = 0
            return merged
        grouped = dataframe.groupby("date", as_index=False)[["cost", "impressions", "clicks", "leads"]].sum().sort_values("date")
        merged = timeline.merge(grouped, on="date", how="left")
        merged["cost"] = pd.to_numeric(merged.get("cost", 0), errors="coerce").fillna(0.0)
        merged["impressions"] = pd.to_numeric(merged.get("impressions", 0), errors="coerce").fillna(0).astype(int)
        merged["clicks"] = pd.to_numeric(merged.get("clicks", 0), errors="coerce").fillna(0).astype(int)
        merged["leads"] = pd.to_numeric(merged.get("leads", 0), errors="coerce").fillna(0).astype(int)
        return merged

    async def metrics_with_growth(self, from_date: date, to_date: date) -> dict[str, object]:
        current_ads = await self._ads_for_range(from_date, to_date)
        current_daily = self._daily_totals_frame(current_ads, from_date, to_date)
        current_revenue_df = await self._revenue_for_range(from_date, to_date)
        current_first_deposit_idr = float(pd.to_numeric(current_revenue_df.get("revenue", 0), errors="coerce").fillna(0).sum()) * float(USD_TO_IDR_RATE)
        previous_from, previous_to = self._previous_period_range(from_date, to_date)
        previous_ads = await self._read_ads_ua_with_range(previous_from, previous_to)
        previous_daily = self._daily_totals_frame(previous_ads, previous_from, previous_to)
        previous_revenue_df = await self._read_revenue_ua_with_range(previous_from, previous_to)
        previous_first_deposit_idr = float(pd.to_numeric(previous_revenue_df.get("revenue", 0), errors="coerce").fillna(0).sum()) * float(USD_TO_IDR_RATE)
        current_cost = float(current_daily["cost"].sum())
        current_google_ua_cost = float(pd.to_numeric(current_ads.loc[current_ads["source"] == "google", "cost"] if not current_ads.empty else pd.Series(dtype=float), errors="coerce").fillna(0).sum())
        current_impressions = int(current_daily["impressions"].sum())
        current_clicks = int(current_daily["clicks"].sum())
        current_leads = await self._total_register_for_range(from_date, to_date)
        previous_cost = float(previous_daily["cost"].sum())
        previous_google_ua_cost = float(pd.to_numeric(previous_ads.loc[previous_ads["source"] == "google", "cost"] if not previous_ads.empty else pd.Series(dtype=float), errors="coerce").fillna(0).sum())
        previous_impressions = int(previous_daily["impressions"].sum())
        previous_clicks = int(previous_daily["clicks"].sum())
        previous_leads = await self._total_register_for_range(previous_from, previous_to)
        current_metrics = {"cost": round(current_cost, 2), "google_user_acquisition_cost": round(current_google_ua_cost, 2), "impressions": current_impressions, "clicks": current_clicks, "leads": current_leads, "cost_leads": round(current_cost / current_leads, 2) if current_leads else 0.0, "first_deposit": round(current_first_deposit_idr, 2), "cost_to_first_deposit": round((current_first_deposit_idr / current_cost) * 100, 2) if current_cost else 0.0}
        previous_metrics = {"cost": round(previous_cost, 2), "google_user_acquisition_cost": round(previous_google_ua_cost, 2), "impressions": previous_impressions, "clicks": previous_clicks, "leads": previous_leads, "cost_leads": round(previous_cost / previous_leads, 2) if previous_leads else 0.0, "first_deposit": round(previous_first_deposit_idr, 2), "cost_to_first_deposit": round((previous_first_deposit_idr / previous_cost) * 100, 2) if previous_cost else 0.0}
        growth = {metric: self._growth_percentage(float(current_metrics[metric]), float(previous_metrics[metric])) for metric in current_metrics.keys()}
        return {"current_period": {"from_date": from_date.isoformat(), "to_date": to_date.isoformat(), "metrics": current_metrics}, "previous_period": {"from_date": previous_from.isoformat(), "to_date": previous_to.isoformat(), "metrics": previous_metrics}, "growth_percentage": growth}


    async def _cost_to_revenue_frames(self, mode: str, from_date: date, to_date: date) -> tuple[pd.DataFrame, pd.DataFrame]:
        if mode == "brand_awareness":
            return (
                await self._read_ads_by_ad_type_with_range("brand_awareness", from_date, to_date),
                pd.DataFrame(columns=["date", "revenue"]),
            )
        if mode == "remarketing":
            return (
                await self._read_ads_by_ad_type_with_range("remarketing", from_date, to_date),
                await self._read_remarketing_revenue_with_range(from_date, to_date),
            )
        if mode == "overall":
            ua_ads, ba_ads, rm_ads, ua_revenue, rm_revenue = await asyncio.gather(
                self._read_ads_by_ad_type_with_range("user_acquisition", from_date, to_date),
                self._read_ads_by_ad_type_with_range("brand_awareness", from_date, to_date),
                self._read_ads_by_ad_type_with_range("remarketing", from_date, to_date),
                self._read_first_deposit_revenue_with_range(from_date, to_date, ad_type="user_acquisition"),
                self._read_remarketing_revenue_with_range(from_date, to_date),
            )
            ads_frames = [frame for frame in (ua_ads, ba_ads, rm_ads) if not frame.empty]
            revenue_frames = [frame for frame in (ua_revenue, rm_revenue) if not frame.empty]
            ads_df = pd.concat(ads_frames, ignore_index=True) if ads_frames else pd.DataFrame(columns=["date", "cost", "impressions", "clicks", "leads", "source"])
            revenue_df = pd.concat(revenue_frames, ignore_index=True) if revenue_frames else pd.DataFrame(columns=["date", "revenue"])
            return ads_df, revenue_df
        return (
            await self._read_ads_by_ad_type_with_range("user_acquisition", from_date, to_date),
            await self._read_first_deposit_revenue_with_range(from_date, to_date, ad_type="user_acquisition"),
        )

    async def cost_to_revenue_metrics_with_growth(self, mode: str, from_date: date, to_date: date) -> dict[str, object]:
        current_ads, current_revenue = await self._cost_to_revenue_frames(mode, from_date, to_date)
        previous_from, previous_to = self._previous_period_range(from_date, to_date)
        previous_ads, previous_revenue = await self._cost_to_revenue_frames(mode, previous_from, previous_to)
        current_cost = float(self._daily_totals_frame(current_ads, from_date, to_date)["cost"].sum())
        previous_cost = float(self._daily_totals_frame(previous_ads, previous_from, previous_to)["cost"].sum())
        current_revenue_idr = float(pd.to_numeric(current_revenue.get("revenue", 0), errors="coerce").fillna(0).sum()) * float(USD_TO_IDR_RATE)
        previous_revenue_idr = float(pd.to_numeric(previous_revenue.get("revenue", 0), errors="coerce").fillna(0).sum()) * float(USD_TO_IDR_RATE)
        current_metrics = {
            "cost_to_revenue_cost": round(current_cost, 2),
            "revenue": round(current_revenue_idr, 2),
            "cost_to_revenue_pct": round((current_revenue_idr / current_cost) * 100, 2) if current_cost else 0.0,
        }
        previous_metrics = {
            "cost_to_revenue_cost": round(previous_cost, 2),
            "revenue": round(previous_revenue_idr, 2),
            "cost_to_revenue_pct": round((previous_revenue_idr / previous_cost) * 100, 2) if previous_cost else 0.0,
        }
        growth = {metric: self._growth_percentage(float(current_metrics[metric]), float(previous_metrics[metric])) for metric in current_metrics.keys()}
        return {"current_period": {"from_date": from_date.isoformat(), "to_date": to_date.isoformat(), "metrics": current_metrics}, "previous_period": {"from_date": previous_from.isoformat(), "to_date": previous_to.isoformat(), "metrics": previous_metrics}, "growth_percentage": growth}

    async def cost_to_revenue_mode_payload(self, mode: str, from_date: date, to_date: date) -> dict[str, object]:
        metrics, chart = await asyncio.gather(
            self.cost_to_revenue_metrics_with_growth(mode=mode, from_date=from_date, to_date=to_date),
            self.cost_to_revenue_chart(from_date=from_date, to_date=to_date, mode=mode),
        )
        return {"metrics_with_growth": metrics, "chart": chart}

    async def cost_to_revenue_modes_payload(self, from_date: date, to_date: date) -> dict[str, object]:
        user_acquisition, brand_awareness, remarketing, overall = await asyncio.gather(
            self.cost_to_revenue_mode_payload("user_acquisition", from_date, to_date),
            self.cost_to_revenue_mode_payload("brand_awareness", from_date, to_date),
            self.cost_to_revenue_mode_payload("remarketing", from_date, to_date),
            self.cost_to_revenue_mode_payload("overall", from_date, to_date),
        )
        return {"user_acquisition": user_acquisition, "brand_awareness": brand_awareness, "remarketing": remarketing, "overall": overall}
