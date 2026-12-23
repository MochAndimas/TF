"""Build Login Activity chart payloads."""

import pandas as pd
import plotly.graph_objects as go

from app.api.v1.functions.activity_chart_payload import _date_labels, _figure_payload


def _empty_figure(title: str, message: str = "No login data for selected date range") -> go.Figure:
    figure = go.Figure()
    figure.update_layout(
        title=title,
        annotations=[{"text": message, "xref": "paper", "yref": "paper", "x": 0.5, "y": 0.5, "showarrow": False}],
    )
    return figure

def _daily_unique(df: pd.DataFrame) -> pd.DataFrame:
    if df.empty:
        return pd.DataFrame(columns=["date", "total_login"])
    daily = (
        df.groupby("date", as_index=False)["email"]
        .nunique()
        .rename(columns={"email": "total_login"})
        .sort_values("date")
    )
    return daily

async def _daily_trend_chart(df: pd.DataFrame) -> dict[str, object]:
    daily = _daily_unique(df)
    if daily.empty:
        return await _figure_payload(_empty_figure("Daily Login"), pd.DataFrame())
    figure = go.Figure()
    figure.add_trace(
        go.Bar(
            x=_date_labels(daily["date"]),
            y=daily["total_login"],
            name="Login",
            text=[f"{int(value):,}" for value in daily["total_login"]],
            textposition="auto",
            hovertemplate="<b>%{x}</b><br>Login: %{y:,}<extra></extra>",
        )
    )
    figure.add_trace(
        go.Scatter(
            x=_date_labels(daily["date"]),
            y=daily["total_login"].rolling(window=7, min_periods=1).mean(),
            name="7D Avg",
            mode="lines+markers",
            hovertemplate="<b>%{x}</b><br>7D Avg: %{y:,.1f}<extra></extra>",
        )
    )
    figure.update_layout(title="Daily Login", xaxis_title="Date", yaxis_title="Login", xaxis=dict(type="category"), legend=dict(orientation="h", y=1.12, x=0))
    return await _figure_payload(figure, daily)

async def _source_mix_chart(df: pd.DataFrame) -> dict[str, object]:
    if df.empty:
        return await _figure_payload(_empty_figure("Login by Source"), pd.DataFrame())
    daily_source = (
        df.groupby(["date", "ad_source"], as_index=False)["email"]
        .nunique()
        .rename(columns={"email": "login"})
        .sort_values(["date", "ad_source"])
    )
    pivot = daily_source.pivot_table(index="date", columns="ad_source", values="login", aggfunc="sum", fill_value=0).reset_index()
    figure = go.Figure()
    date_labels = _date_labels(pivot["date"])
    source_order = ["google_ads", "facebook_ads", "tiktok_ads", "unknown"]
    for source in [item for item in source_order if item in pivot.columns] + [item for item in pivot.columns if item not in {"date", *source_order}]:
        figure.add_trace(
            go.Bar(
                x=date_labels,
                y=pivot[source],
                name=source.replace("_", " ").title(),
                hovertemplate="<b>%{x}</b><br>Login: %{y:,}<extra></extra>",
            )
        )
    figure.update_layout(title="Login by Source", xaxis_title="Date", yaxis_title="Login", barmode="stack", xaxis=dict(type="category"), legend=dict(orientation="h", y=1.12, x=0))
    return await _figure_payload(figure, pivot)

async def _top_campaign_chart(df: pd.DataFrame, top_n: int = 15) -> dict[str, object]:
    if df.empty:
        return await _figure_payload(_empty_figure(f"Top {top_n} Campaigns by Login"), pd.DataFrame())
    campaign_df = (
        df.groupby(["campaign_id", "campaign_name", "ad_source", "ad_type"], as_index=False)["email"]
        .nunique()
        .rename(columns={"email": "total_login"})
        .sort_values("total_login", ascending=False)
        .head(top_n)
        .sort_values("total_login", ascending=True)
    )
    campaign_df["short_name"] = campaign_df["campaign_name"].astype(str).apply(lambda value: value if len(value) <= 42 else f"{value[:39]}...")
    figure = go.Figure(
        data=[
            go.Bar(
                x=campaign_df["total_login"],
                y=campaign_df["short_name"],
                orientation="h",
                text=[f"{int(value):,}" for value in campaign_df["total_login"]],
                textposition="auto",
                customdata=campaign_df[["campaign_id", "ad_source", "ad_type"]].to_numpy(),
                hovertemplate="<b>%{y}</b><br>ID: %{customdata[0]}<br>Source: %{customdata[1]}<br>Type: %{customdata[2]}<br>Login: %{x:,}<extra></extra>",
            )
        ]
    )
    figure.update_layout(title=f"Top {top_n} Campaigns by Login", xaxis_title="Login", yaxis_title="")
    return await _figure_payload(figure, campaign_df.drop(columns=["short_name"]))

async def _cumulative_trend_chart(df: pd.DataFrame, top_n: int = 8) -> dict[str, object]:
    if df.empty:
        return await _figure_payload(_empty_figure("Cumulative Login by Campaign"), pd.DataFrame())
    daily = (
        df.groupby(["date", "campaign_id", "campaign_name"], as_index=False)["email"]
        .nunique()
        .rename(columns={"email": "daily_login"})
        .sort_values(["campaign_name", "date"])
    )
    top_campaigns = (
        daily.groupby(["campaign_id", "campaign_name"], as_index=False)["daily_login"]
        .sum()
        .sort_values("daily_login", ascending=False)
        .head(top_n)
    )
    selected = daily.loc[daily["campaign_id"].isin(top_campaigns["campaign_id"])].copy()
    selected["cumulative_login"] = selected.groupby("campaign_id")["daily_login"].cumsum()
    figure = go.Figure()
    ordered_campaigns = top_campaigns.sort_values("daily_login", ascending=False)
    for _, campaign in ordered_campaigns.iterrows():
        subset = selected.loc[selected["campaign_id"] == campaign["campaign_id"]].sort_values("date")
        if subset.empty:
            continue
        campaign_name = str(campaign["campaign_name"])
        short_name = campaign_name if len(campaign_name) <= 34 else f"{campaign_name[:31]}..."
        figure.add_trace(
            go.Scatter(
                x=_date_labels(subset["date"]),
                y=subset["cumulative_login"],
                mode="lines+markers",
                name=short_name,
                customdata=subset[["campaign_id", "daily_login"]].to_numpy(),
                hovertemplate="<b>%{fullData.name}</b><br>ID: %{customdata[0]}<br><b>%{x}</b><br>Daily: %{customdata[1]:,}<br>Cumulative: %{y:,}<extra></extra>",
            )
        )
    figure.update_layout(
        title=f"Cumulative Login by Campaign (Top {top_n})",
        xaxis_title="Date",
        yaxis_title="Login",
        xaxis=dict(type="category"),
        legend=dict(orientation="h", y=1.18, x=0),
    )
    rows = selected.rename(columns={"daily_login": "total_login"})
    return await _figure_payload(figure, rows)

async def _campaign_heatmap_chart(df: pd.DataFrame, top_n: int = 12) -> dict[str, object]:
    if df.empty:
        return await _figure_payload(_empty_figure("Daily Login Heatmap"), pd.DataFrame())
    daily = (
        df.groupby(["date", "campaign_id", "campaign_name"], as_index=False)["email"]
        .nunique()
        .rename(columns={"email": "total_login"})
    )
    top_campaigns = (
        daily.groupby(["campaign_id", "campaign_name"], as_index=False)["total_login"]
        .sum()
        .sort_values("total_login", ascending=False)
        .head(top_n)
    )
    selected = daily.loc[daily["campaign_id"].isin(top_campaigns["campaign_id"])].copy()
    selected["campaign_label"] = selected["campaign_name"].astype(str).apply(lambda value: value if len(value) <= 42 else f"{value[:39]}...")
    heatmap = selected.pivot_table(index="campaign_label", columns="date", values="total_login", aggfunc="sum", fill_value=0)
    ordered_labels = selected.groupby("campaign_label")["total_login"].sum().sort_values(ascending=True).index.tolist()
    heatmap = heatmap.reindex(ordered_labels)
    date_labels = pd.to_datetime(heatmap.columns).strftime("%b %d\n%Y").tolist()
    figure = go.Figure(
        data=[
            go.Heatmap(
                x=date_labels,
                y=heatmap.index.tolist(),
                z=heatmap.to_numpy(),
                colorscale="Blues",
                colorbar=dict(title="Login"),
                hovertemplate="<b>%{y}</b><br><b>%{x}</b><br>Login: %{z:,}<extra></extra>",
            )
        ]
    )
    figure.update_layout(
        title=f"Daily Login Heatmap (Top {top_n} Campaigns)",
        xaxis_title="Date",
        yaxis_title="",
        xaxis=dict(type="category"),
    )
    return await _figure_payload(figure, selected[["date", "campaign_id", "campaign_name", "total_login"]].sort_values(["date", "campaign_name"]))

async def _type_mix_chart(df: pd.DataFrame) -> dict[str, object]:
    if df.empty:
        return await _figure_payload(_empty_figure("Login by Campaign Type"), pd.DataFrame())
    type_df = (
        df.groupby("ad_type", as_index=False)["email"]
        .nunique()
        .rename(columns={"email": "total_login"})
        .sort_values("total_login", ascending=False)
    )
    figure = go.Figure(
        data=[
            go.Pie(
                labels=type_df["ad_type"].str.replace("_", " ").str.title(),
                values=type_df["total_login"],
                hole=0.48,
                hovertemplate="<b>%{label}</b><br>Login: %{value:,}<br>Share: %{percent}<extra></extra>",
            )
        ]
    )
    figure.update_layout(title="Login by Campaign Type", legend=dict(orientation="h", y=-0.05, x=0))
    return await _figure_payload(figure, type_df)
