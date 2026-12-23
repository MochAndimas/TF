"""Chart payloads for Overview leads acquisition."""

import asyncio
import json
from datetime import date

import pandas as pd
import plotly.graph_objects as go
import plotly.utils

from app.utils.overview.shared import USD_TO_IDR_RATE


class OverviewLeadsFigures:
    """Build charts using the service data and calculation helpers."""

    async def leads_by_source(self, from_date: date, to_date: date) -> dict[str, object]:
        ads_df = await self._ads_for_range(from_date, to_date)
        if ads_df.empty:
            figure = go.Figure()
            figure.update_layout(title="Register by Source", showlegend=False, annotations=[{"text": "No data available", "xref": "paper", "yref": "paper", "x": 0.5, "y": 0.5, "showarrow": False}])
            chart_json = await asyncio.to_thread(json.dumps, figure, cls=plotly.utils.PlotlyJSONEncoder)
            return {"table_rows": [], "pie_chart": {"rows": [], "figure": json.loads(chart_json)}}
        grouped = ads_df.groupby("source", as_index=False)[["cost", "impressions", "clicks", "leads"]].sum().sort_values("leads", ascending=False)
        total_leads = float(grouped["leads"].sum())
        grouped["cost_per_lead"] = grouped.apply(lambda row: round(float(row["cost"]) / float(row["leads"]), 2) if float(row["leads"]) else 0.0, axis=1)
        grouped["leads_share_pct"] = grouped.apply(lambda row: round((float(row["leads"]) / total_leads) * 100, 2) if total_leads else 0.0, axis=1)
        table_rows = [{"source": str(row["source"]).title(), "cost": float(row["cost"]), "impressions": int(row["impressions"]), "clicks": int(row["clicks"]), "leads": int(row["leads"]), "cost_per_lead": float(row["cost_per_lead"]), "leads_share_pct": float(row["leads_share_pct"])} for _, row in grouped.iterrows()]
        labels = [str(value).title() for value in grouped["source"].tolist()]
        values = [float(value) for value in grouped["leads"].tolist()]
        pie_figure = go.Figure(data=[go.Pie(labels=labels, values=values, hole=0.38, textinfo="label+percent", hovertemplate="<b>%{label}</b><br>Register: %{value:,}<extra></extra>")])
        pie_figure.update_layout(title="Register by Source", showlegend=False, margin=dict(l=24, r=24, t=56, b=24))
        pie_json = await asyncio.to_thread(json.dumps, pie_figure, cls=plotly.utils.PlotlyJSONEncoder)
        return {"table_rows": table_rows, "pie_chart": {"rows": [{"label": label, "leads": float(value)} for label, value in zip(labels, values)], "figure": json.loads(pie_json)}}

    async def cost_vs_leads_chart(self, from_date: date, to_date: date) -> dict[str, object]:
        ads_df = await self._ads_for_range(from_date, to_date)
        daily = self._daily_totals_frame(ads_df, from_date, to_date)
        daily["cost_leads"] = daily.apply(lambda row: round(float(row["cost"]) / float(row["leads"]), 2) if float(row["leads"]) else 0.0, axis=1)
        figure = go.Figure()
        figure.add_trace(go.Bar(x=pd.to_datetime(daily["date"]).dt.strftime("%b %d\n%Y").tolist(), y=pd.to_numeric(daily["cost"], errors="coerce").fillna(0).tolist(), name="Cost", marker_color="#6176ff", hovertemplate="<b>%{x}</b><br>Cost: Rp. %{y:,.0f}<extra></extra>"))
        figure.add_trace(go.Scatter(x=pd.to_datetime(daily["date"]).dt.strftime("%b %d\n%Y").tolist(), y=pd.to_numeric(daily["cost_leads"], errors="coerce").fillna(0).tolist(), mode="lines+markers", name="Cost/Register", yaxis="y2", line=dict(color="#ff6248", width=2), hovertemplate="<b>%{x}</b><br>Cost/Register: Rp. %{y:,.0f}<extra></extra>"))
        figure.update_layout(title="Overall Cost per Register - All Platforms", xaxis=dict(type="category"), yaxis=dict(title="Cost"), yaxis2=dict(title="Cost/Register", overlaying="y", side="right"), legend=dict(orientation="h", y=1.1, x=0))
        chart_json = await asyncio.to_thread(json.dumps, figure, cls=plotly.utils.PlotlyJSONEncoder)
        rows = [{"date": row["date"].isoformat(), "cost": float(row["cost"]), "leads": int(row["leads"]), "cost_leads": float(row["cost_leads"])} for _, row in daily.iterrows()]
        return {"rows": rows, "figure": json.loads(chart_json)}

    async def leads_per_day_chart(self, from_date: date, to_date: date) -> dict[str, object]:
        register_df = await self._read_daily_register_db(from_date=from_date, to_date=to_date)
        timeline = pd.DataFrame({"date": pd.date_range(start=from_date, end=to_date, freq="D").date})
        if register_df.empty:
            daily = timeline.copy()
            daily["leads"] = 0
        else:
            grouped = register_df.groupby("date", as_index=False)["leads"].sum().sort_values("date")
            daily = timeline.merge(grouped, on="date", how="left")
            daily["leads"] = pd.to_numeric(daily["leads"], errors="coerce").fillna(0).astype(int)
        figure = go.Figure(data=[go.Bar(x=pd.to_datetime(daily["date"]).dt.strftime("%b %d\n%Y").tolist(), y=pd.to_numeric(daily["leads"], errors="coerce").fillna(0).tolist(), name="Register", marker_color="#6176ff", hovertemplate="<b>%{x}</b><br>Register: %{y:,}<extra></extra>")])
        figure.update_layout(title="Register per Day", xaxis=dict(type="category"), yaxis=dict(title="Register"))
        chart_json = await asyncio.to_thread(json.dumps, figure, cls=plotly.utils.PlotlyJSONEncoder)
        rows = [{"date": row["date"].isoformat(), "leads": int(row["leads"])} for _, row in daily.iterrows()]
        return {"rows": rows, "figure": json.loads(chart_json)}

    async def cost_to_revenue_chart(self, from_date: date, to_date: date, mode: str = "user_acquisition") -> dict[str, object]:
        ads_df, revenue_df = await self._cost_to_revenue_frames(mode, from_date, to_date)
        daily_cost = self._daily_totals_frame(ads_df, from_date, to_date)[["date", "cost"]].copy()
        timeline = pd.DataFrame({"date": pd.date_range(start=from_date, end=to_date, freq="D").date})
        revenue_by_date = revenue_df.copy()
        if revenue_by_date.empty:
            revenue_by_date = pd.DataFrame(columns=["date", "revenue"])
        revenue_by_date["date"] = pd.to_datetime(revenue_by_date.get("date"), errors="coerce").dt.date
        revenue_by_date["revenue"] = pd.to_numeric(revenue_by_date.get("revenue", 0), errors="coerce").fillna(0.0)
        revenue_by_date = revenue_by_date.groupby("date", as_index=False)["revenue"].sum()
        daily_revenue = timeline.merge(revenue_by_date, on="date", how="left")
        daily_revenue["revenue"] = pd.to_numeric(daily_revenue.get("revenue", 0), errors="coerce").fillna(0.0)
        daily = daily_cost.merge(daily_revenue[["date", "revenue"]], on="date", how="left")
        daily["cost"] = pd.to_numeric(daily.get("cost", 0), errors="coerce").fillna(0.0)
        daily["revenue"] = pd.to_numeric(daily.get("revenue", 0), errors="coerce").fillna(0.0)
        daily["revenue_idr"] = daily["revenue"] * float(USD_TO_IDR_RATE)
        daily["first_deposit_idr"] = daily["revenue_idr"]
        daily["cost_to_revenue_pct"] = daily.apply(lambda row: round((float(row["revenue_idr"]) / float(row["cost"])) * 100, 2) if float(row["cost"]) else 0.0, axis=1)
        figure = go.Figure()
        date_labels = pd.to_datetime(daily["date"]).dt.strftime("%b %d\n%Y").tolist()
        figure.add_trace(go.Bar(x=date_labels, y=pd.to_numeric(daily["cost"], errors="coerce").fillna(0).tolist(), name="Cost", marker_color="#6176ff", yaxis="y", offsetgroup="cost", hovertemplate="<b>%{x}</b><br>Cost: Rp. %{y:,.0f}<extra></extra>"))
        figure.add_trace(go.Bar(x=date_labels, y=pd.to_numeric(daily["revenue_idr"], errors="coerce").fillna(0).tolist(), name="Revenue", marker_color="#13c39c", yaxis="y2", offsetgroup="deposit", hovertemplate="<b>%{x}</b><br>Revenue: Rp. %{y:,.0f}<extra></extra>"))
        figure.add_trace(go.Scatter(x=date_labels, y=pd.to_numeric(daily["cost_to_revenue_pct"], errors="coerce").fillna(0).tolist(), mode="lines+markers", name="Cost To Deposit", yaxis="y3", line=dict(color="#ff6248", width=2), hovertemplate="<b>%{x}</b><br>Cost To Deposit: %{y:.2f}%<extra></extra>"))
        figure.update_layout(title="Cost To Deposit Per Hari", barmode="group", xaxis=dict(type="category"), yaxis=dict(title="Cost"), yaxis2=dict(title="Deposit", overlaying="y", side="right", anchor="free", position=0.94, showgrid=False), yaxis3=dict(title="Cost To Deposit", overlaying="y", side="right", anchor="free", position=1, ticksuffix="%", showgrid=False), legend=dict(orientation="h", y=1.12, x=0))
        chart_json = await asyncio.to_thread(json.dumps, figure, cls=plotly.utils.PlotlyJSONEncoder)
        rows = [{"date": row["date"].isoformat(), "cost": float(row["cost"]), "first_deposit_idr": float(row["first_deposit_idr"]), "revenue_idr": float(row["revenue_idr"]), "cost_to_revenue_pct": float(row["cost_to_revenue_pct"])} for _, row in daily.iterrows()]
        return {"rows": rows, "figure": json.loads(chart_json)}
