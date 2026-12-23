"""Plotly figures for Install analytics."""

import pandas as pd
import plotly.graph_objects as go


def _date_labels(series: pd.Series) -> list[str]:
    return pd.to_datetime(series).dt.strftime("%b %d\n%Y").tolist()


def _build_overview_figure(df: pd.DataFrame) -> go.Figure:
    figure = go.Figure()
    if df.empty:
        figure.update_layout(
            title="Daily Installs - All Platforms",
            annotations=[{"text": "No data available", "xref": "paper", "yref": "paper", "x": 0.5, "y": 0.5, "showarrow": False}],
        )
        return figure

    colors = {"Google Play": "#4C78FF", "Apple App Store": "#FF4B4B"}
    for platform in ("Google Play", "Apple App Store"):
        subset = df[df["platform"] == platform]
        if subset.empty:
            continue
        labels = _date_labels(subset["date"])
        figure.add_trace(
            go.Bar(
                x=labels,
                y=subset["installers"],
                name=f"{platform} Installers",
                marker_color=colors[platform],
                offsetgroup="installers",
                legendgroup=platform,
            )
        )
        figure.add_trace(
            go.Bar(
                x=labels,
                y=subset["uninstallers"],
                name=f"{platform} Uninstallers",
                marker_color=colors[platform],
                marker_pattern_shape="/",
                offsetgroup="uninstallers",
                legendgroup=platform,
            )
        )
    figure.update_layout(
        title="Daily Installers & Uninstallers - All Platforms",
        barmode="relative",
        xaxis=dict(title="Date", type="category"),
        yaxis=dict(title="Installs"),
        legend=dict(orientation="h", y=1.18, x=0),
    )
    return figure


def _build_active_device_trend_figure(df: pd.DataFrame) -> go.Figure:
    figure = go.Figure()
    if df.empty:
        figure.update_layout(
            title="Active Devices Trend (First Available Day = 100)",
            annotations=[{"text": "No data available", "xref": "paper", "yref": "paper", "x": 0.5, "y": 0.5, "showarrow": False}],
        )
        return figure

    colors = {"Google Play": "#4C78FF", "Apple App Store": "#FF4B4B"}
    for platform in ("Google Play", "Apple App Store"):
        subset = df[df["platform"] == platform].sort_values("date").copy()
        if subset.empty:
            continue
        non_zero = subset.loc[subset["active_devices"] > 0, "active_devices"]
        baseline = float(non_zero.iloc[0]) if not non_zero.empty else 0.0
        subset["active_device_index"] = (
            subset["active_devices"].astype(float).div(baseline).mul(100)
            if baseline
            else 0.0
        )
        figure.add_trace(
            go.Scatter(
                x=_date_labels(subset["date"]),
                y=subset["active_device_index"],
                customdata=subset[["active_devices"]].values,
                name=platform,
                mode="lines+markers",
                line=dict(color=colors[platform], width=3),
                hovertemplate=(
                    "<b>%{x}</b><br>"
                    + "Trend Index: %{y:.2f}<br>"
                    + "Active Devices: %{customdata[0]:,}<extra></extra>"
                ),
            )
        )
    figure.add_hline(y=100, line_dash="dot", line_color="rgba(255,255,255,0.35)")
    figure.update_layout(
        title="Active Devices Trend (First Available Day = 100)",
        xaxis=dict(title="Date", type="category"),
        yaxis=dict(title="Trend Index"),
        legend=dict(orientation="h", y=1.15, x=0),
    )
    return figure


def _build_daily_figure(df: pd.DataFrame) -> go.Figure:
    figure = go.Figure()
    if df.empty:
        figure.update_layout(
            title="Daily Installs",
            annotations=[{"text": "No data available", "xref": "paper", "yref": "paper", "x": 0.5, "y": 0.5, "showarrow": False}],
        )
        return figure

    labels = _date_labels(df["date"])
    for column, label in [("installers", "Installers"), ("uninstallers", "Uninstallers")]:
        figure.add_trace(
            go.Bar(
                x=labels,
                y=df[column],
                name=label,
                hovertemplate=f"<b>%{{x}}</b><br>{label}: %{{y:,}}<extra></extra>",
            )
        )
    figure.add_trace(
        go.Scatter(
            x=labels,
            y=df["active_devices"],
            name="Active Devices",
            mode="lines+markers",
            yaxis="y2",
            hovertemplate="<b>%{x}</b><br>Active Devices: %{y:,}<extra></extra>",
        )
    )
    figure.update_layout(
        title="Daily Installs",
        xaxis_title="Date",
        yaxis_title="Installs",
        yaxis2=dict(title="Active Devices", overlaying="y", side="right", showgrid=False),
        xaxis=dict(type="category"),
        barmode="group",
        legend=dict(orientation="h", y=1.14, x=0),
    )
    return figure
