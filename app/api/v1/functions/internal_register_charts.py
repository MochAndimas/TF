"""Build Internal Register chart payloads."""

import pandas as pd
import plotly.graph_objects as go

from app.api.v1.functions.activity_chart_payload import _date_labels, _figure_payload


def _empty_figure(title: str, message: str = "No register data for selected date range") -> go.Figure:
    figure = go.Figure()
    figure.update_layout(
        title=title,
        annotations=[
            {
                "text": message,
                "xref": "paper",
                "yref": "paper",
                "x": 0.5,
                "y": 0.5,
                "showarrow": False,
            }
        ],
    )
    return figure

async def _daily_trend_chart(df: pd.DataFrame) -> dict[str, object]:
    if df.empty:
        return await _figure_payload(_empty_figure("Daily Internal Register"), pd.DataFrame())

    daily = df.groupby("date", as_index=False)["total_regis"].sum().sort_values("date")
    figure = go.Figure()
    figure.add_trace(
        go.Bar(
            x=_date_labels(daily["date"]),
            y=daily["total_regis"],
            name="Register",
            text=[f"{int(value):,}" for value in daily["total_regis"]],
            textposition="auto",
            hovertemplate="<b>%{x}</b><br>Register: %{y:,}<extra></extra>",
        )
    )
    figure.add_trace(
        go.Scatter(
            x=_date_labels(daily["date"]),
            y=daily["total_regis"].rolling(window=7, min_periods=1).mean(),
            name="7D Avg",
            mode="lines+markers",
            hovertemplate="<b>%{x}</b><br>7D Avg: %{y:,.1f}<extra></extra>",
        )
    )
    figure.update_layout(title="Daily Internal Register", xaxis_title="Date", yaxis_title="Register", xaxis=dict(type="category"), legend=dict(orientation="h", y=1.12, x=0))
    return await _figure_payload(figure, daily)

async def _source_mix_chart(df: pd.DataFrame) -> dict[str, object]:
    if df.empty:
        return await _figure_payload(_empty_figure("Register by Source"), pd.DataFrame())

    daily_source = df.groupby(["date", "ad_source"], as_index=False)["total_regis"].sum().sort_values(["date", "ad_source"])
    pivot = daily_source.pivot_table(index="date", columns="ad_source", values="total_regis", aggfunc="sum", fill_value=0).reset_index()
    figure = go.Figure()
    date_labels = _date_labels(pivot["date"])
    source_order = ["google_ads", "facebook_ads", "tiktok_ads", "unknown"]
    for source in [item for item in source_order if item in pivot.columns] + [item for item in pivot.columns if item not in {"date", *source_order}]:
        figure.add_trace(
            go.Bar(
                x=date_labels,
                y=pivot[source],
                name=source.replace("_", " ").title(),
                hovertemplate="<b>%{x}</b><br>Register: %{y:,}<extra></extra>",
            )
        )
    figure.update_layout(title="Register by Source", xaxis_title="Date", yaxis_title="Register", barmode="stack", xaxis=dict(type="category"), legend=dict(orientation="h", y=1.12, x=0))
    return await _figure_payload(figure, pivot)

async def _cumulative_trend_chart(df: pd.DataFrame, top_n: int = 8) -> dict[str, object]:
    if df.empty:
        return await _figure_payload(_empty_figure("Cumulative Register by Campaign"), pd.DataFrame())

    top_campaigns = (
        df.groupby(["campaign_id", "campaign_name"], as_index=False)["total_regis"]
        .sum()
        .sort_values("total_regis", ascending=False)
        .head(top_n)
    )
    daily = (
        df.loc[df["campaign_id"].isin(top_campaigns["campaign_id"])]
        .groupby(["date", "campaign_id", "campaign_name"], as_index=False)["total_regis"]
        .sum()
        .sort_values(["campaign_name", "date"])
    )
    daily["cumulative_register"] = daily.groupby("campaign_id")["total_regis"].cumsum()
    figure = go.Figure()
    ordered_campaigns = top_campaigns.sort_values("total_regis", ascending=False)
    for _, campaign in ordered_campaigns.iterrows():
        subset = daily.loc[daily["campaign_id"] == campaign["campaign_id"]].sort_values("date")
        if subset.empty:
            continue
        campaign_name = str(campaign["campaign_name"])
        short_name = campaign_name if len(campaign_name) <= 34 else f"{campaign_name[:31]}..."
        figure.add_trace(
            go.Scatter(
                x=_date_labels(subset["date"]),
                y=subset["cumulative_register"],
                mode="lines+markers",
                name=short_name,
                customdata=subset[["campaign_id", "total_regis"]].to_numpy(),
                hovertemplate="<b>%{fullData.name}</b><br>ID: %{customdata[0]}<br><b>%{x}</b><br>Daily: %{customdata[1]:,}<br>Cumulative: %{y:,}<extra></extra>",
            )
        )
    figure.update_layout(
        title=f"Cumulative Register by Campaign (Top {top_n})",
        xaxis_title="Date",
        yaxis_title="Register",
        xaxis=dict(type="category"),
        legend=dict(orientation="h", y=1.18, x=0),
    )
    return await _figure_payload(figure, daily)

async def _campaign_heatmap_chart(df: pd.DataFrame, top_n: int = 12) -> dict[str, object]:
    if df.empty:
        return await _figure_payload(_empty_figure("Daily Register Heatmap"), pd.DataFrame())

    top_campaigns = (
        df.groupby(["campaign_id", "campaign_name"], as_index=False)["total_regis"]
        .sum()
        .sort_values("total_regis", ascending=False)
        .head(top_n)
    )
    selected = df.loc[df["campaign_id"].isin(top_campaigns["campaign_id"])].copy()
    selected["campaign_label"] = selected["campaign_name"].astype(str).apply(lambda value: value if len(value) <= 42 else f"{value[:39]}...")
    heatmap = selected.pivot_table(
        index="campaign_label",
        columns="date",
        values="total_regis",
        aggfunc="sum",
        fill_value=0,
    )
    ordered_labels = (
        selected.groupby("campaign_label")["total_regis"]
        .sum()
        .sort_values(ascending=True)
        .index
        .tolist()
    )
    heatmap = heatmap.reindex(ordered_labels)
    date_labels = pd.to_datetime(heatmap.columns).strftime("%b %d\n%Y").tolist()
    figure = go.Figure(
        data=[
            go.Heatmap(
                x=date_labels,
                y=heatmap.index.tolist(),
                z=heatmap.to_numpy(),
                colorscale="Blues",
                colorbar=dict(title="Register"),
                hovertemplate="<b>%{y}</b><br><b>%{x}</b><br>Register: %{z:,}<extra></extra>",
            )
        ]
    )
    figure.update_layout(
        title=f"Daily Register Heatmap (Top {top_n} Campaigns)",
        xaxis_title="Date",
        yaxis_title="",
        xaxis=dict(type="category"),
    )
    rows = selected[["date", "campaign_id", "campaign_name", "total_regis"]].sort_values(["date", "campaign_name"])
    return await _figure_payload(figure, rows)

async def _type_mix_chart(df: pd.DataFrame) -> dict[str, object]:
    if df.empty:
        return await _figure_payload(_empty_figure("Register by Campaign Type"), pd.DataFrame())

    type_df = df.groupby("ad_type", as_index=False)["total_regis"].sum().sort_values("total_regis", ascending=False)
    figure = go.Figure(
        data=[
            go.Pie(
                labels=type_df["ad_type"].str.replace("_", " ").str.title(),
                values=type_df["total_regis"],
                hole=0.48,
                hovertemplate="<b>%{label}</b><br>Register: %{value:,}<br>Share: %{percent}<extra></extra>",
            )
        ]
    )
    figure.update_layout(title="Register by Campaign Type", legend=dict(orientation="h", y=-0.05, x=0))
    return await _figure_payload(figure, type_df)

async def _tag_mix_chart(df: pd.DataFrame) -> dict[str, object]:
    if df.empty:
        return await _figure_payload(_empty_figure("Register by Tag"), pd.DataFrame())

    tag_df = df.groupby("tag_name", as_index=False)["total_regis"].sum().sort_values("total_regis", ascending=False)
    total = float(tag_df["total_regis"].sum()) or 1.0
    tag_df["share_pct"] = tag_df["total_regis"].apply(lambda value: round((float(value) / total) * 100, 2))
    figure = go.Figure(
        data=[
            go.Pie(
                labels=tag_df["tag_name"],
                values=tag_df["total_regis"],
                hole=0.46,
                textinfo="label+percent",
                insidetextorientation="radial",
                hovertemplate="<b>%{label}</b><br>Register: %{value:,}<br>Share: %{percent}<extra></extra>",
            )
        ]
    )
    figure.update_layout(title="Register by Tag", legend=dict(orientation="h", y=1.08, x=0))
    return await _figure_payload(figure, tag_df)

async def _top_campaign_chart(df: pd.DataFrame, top_n: int = 15) -> dict[str, object]:
    if df.empty:
        return await _figure_payload(_empty_figure(f"Top {top_n} Campaigns by Register"), pd.DataFrame())

    campaign_df = (
        df.groupby(["campaign_id", "campaign_name", "ad_source", "ad_type"], as_index=False)["total_regis"]
        .sum()
        .sort_values("total_regis", ascending=False)
        .head(top_n)
        .sort_values("total_regis", ascending=True)
    )
    campaign_df["short_name"] = campaign_df["campaign_name"].astype(str).apply(lambda value: value if len(value) <= 42 else f"{value[:39]}...")
    figure = go.Figure(
        data=[
            go.Bar(
                x=campaign_df["total_regis"],
                y=campaign_df["short_name"],
                orientation="h",
                text=[f"{int(value):,}" for value in campaign_df["total_regis"]],
                textposition="auto",
                customdata=campaign_df[["campaign_id", "ad_source", "ad_type"]].to_numpy(),
                hovertemplate="<b>%{y}</b><br>ID: %{customdata[0]}<br>Source: %{customdata[1]}<br>Type: %{customdata[2]}<br>Register: %{x:,}<extra></extra>",
            )
        ]
    )
    figure.update_layout(title=f"Top {top_n} Campaigns by Register", xaxis_title="Register", yaxis_title="")
    return await _figure_payload(figure, campaign_df.drop(columns=["short_name"]))
