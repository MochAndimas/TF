"""Plotly figures for YouTube analytics."""

import pandas as pd
import plotly.graph_objects as go


def _date_labels(series: pd.Series) -> list[str]:
    return pd.to_datetime(series).dt.strftime("%b %d\n%Y").tolist()


def _build_views_figure(df: pd.DataFrame) -> go.Figure:
    figure = go.Figure()
    if df.empty:
        figure.update_layout(title="Daily Views & Watch Hours")
        return figure

    labels = _date_labels(df["date"])
    figure.add_trace(
        go.Bar(
            x=labels,
            y=df["views"],
            name="Views",
            hovertemplate="<b>%{x}</b><br>Views: %{y:,}<extra></extra>",
        )
    )
    figure.add_trace(
        go.Scatter(
            x=labels,
            y=df["watch_hours"],
            name="Watch Hours",
            mode="lines+markers",
            yaxis="y2",
            hovertemplate="<b>%{x}</b><br>Watch Hours: %{y:,.2f} h<extra></extra>",
        )
    )
    figure.update_layout(
        title="Daily Views & Watch Hours",
        xaxis_title="Date",
        yaxis_title="Views",
        yaxis2=dict(title="Watch Hours", overlaying="y", side="right", showgrid=False),
        xaxis=dict(type="category"),
        legend=dict(orientation="h", y=1.14, x=0),
        paper_bgcolor="rgba(0,0,0,0)",
        plot_bgcolor="rgba(0,0,0,0)",
    )
    return figure


def _build_subscribers_figure(df: pd.DataFrame) -> go.Figure:
    figure = go.Figure()
    if df.empty:
        figure.update_layout(title="Subscribers Growth")
        return figure

    labels = _date_labels(df["date"])
    for column, label in [
        ("subscribers_gained", "Subscribers Gained"),
        ("subscribers_lost", "Subscribers Lost"),
    ]:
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
            y=df["net_subscribers"],
            name="Net Subscribers",
            mode="lines+markers",
            hovertemplate="<b>%{x}</b><br>Net Subscribers: %{y:,}<extra></extra>",
        )
    )
    figure.update_layout(
        title="Subscribers Growth",
        xaxis_title="Date",
        yaxis_title="Subscribers",
        barmode="group",
        xaxis=dict(type="category"),
        legend=dict(orientation="h", y=1.14, x=0),
        paper_bgcolor="rgba(0,0,0,0)",
        plot_bgcolor="rgba(0,0,0,0)",
    )
    return figure


def _build_engagement_figure(df: pd.DataFrame) -> go.Figure:
    figure = go.Figure()
    if df.empty:
        figure.update_layout(title="Daily Engagement")
        return figure

    labels = _date_labels(df["date"])
    for column, label in [("likes", "Likes"), ("comments", "Comments"), ("shares", "Shares")]:
        figure.add_trace(
            go.Bar(
                x=labels,
                y=df[column],
                name=label,
                hovertemplate=f"<b>%{{x}}</b><br>{label}: %{{y:,}}<extra></extra>",
            )
        )
    figure.update_layout(
        title="Daily Engagement",
        xaxis_title="Date",
        yaxis_title="Engagement",
        barmode="stack",
        xaxis=dict(type="category"),
        legend=dict(orientation="h", y=1.14, x=0),
        paper_bgcolor="rgba(0,0,0,0)",
        plot_bgcolor="rgba(0,0,0,0)",
    )
    return figure


def _build_media_type_figure(summary: dict[str, object]) -> go.Figure:
    df = pd.DataFrame(summary.get("by_type", []) if isinstance(summary, dict) else [])
    figure = go.Figure()
    if df.empty:
        figure.update_layout(title="Content Type Performance")
        return figure

    for column, label in [("views", "Views"), ("total_engagement", "Engagement"), ("subscribers_gained", "Subscribers Gained")]:
        figure.add_trace(
            go.Bar(
                x=df["content_type"],
                y=pd.to_numeric(df[column], errors="coerce").fillna(0),
                name=label,
                hovertemplate=f"<b>%{{x}}</b><br>{label}: %{{y:,}}<extra></extra>",
            )
        )
    figure.update_layout(
        title="Content Type Performance",
        xaxis_title="Content Type",
        yaxis_title="Volume",
        barmode="group",
        legend=dict(orientation="h", y=1.14, x=0),
        paper_bgcolor="rgba(0,0,0,0)",
        plot_bgcolor="rgba(0,0,0,0)",
    )
    return figure


def _build_top_media_figure(df: pd.DataFrame) -> go.Figure:
    figure = go.Figure()
    if df.empty:
        figure.update_layout(title="Top 5 YouTube Content")
        return figure

    top_df = df.head(5).sort_values("views", ascending=True).copy()
    top_df["label"] = (
        top_df["content_type"].str.title()
        + " | "
        + pd.to_datetime(top_df["date"]).dt.strftime("%b %d")
        + " | "
        + top_df["title"].str.replace(r"\s+", " ", regex=True).str.slice(0, 56)
    )
    figure.add_trace(
        go.Bar(
            y=top_df["label"],
            x=top_df["views"],
            name="Views",
            orientation="h",
            customdata=top_df[["watch_hours", "total_engagement", "average_view_percentage"]].values,
            hovertemplate=(
                "<b>%{y}</b><br>"
                "Views: %{x:,}<br>"
                "Watch Hours: %{customdata[0]:,.2f} h<br>"
                "Engagement: %{customdata[1]:,}<br>"
                "Avg % Viewed: %{customdata[2]:,.2f}%<extra></extra>"
            ),
        )
    )
    figure.update_layout(
        title="Top 5 YouTube Content by Views",
        xaxis_title="Views",
        yaxis_title=None,
        margin=dict(l=18, r=18, t=70, b=36),
        paper_bgcolor="rgba(0,0,0,0)",
        plot_bgcolor="rgba(0,0,0,0)",
    )
    return figure


def _build_media_activity_figure(df: pd.DataFrame) -> go.Figure:
    figure = go.Figure()
    if df.empty:
        figure.update_layout(title="Media Performance by Upload Date")
        return figure

    for content_type in sorted(df["content_type"].dropna().unique()):
        subset = df[df["content_type"] == content_type]
        figure.add_trace(
            go.Bar(
                x=_date_labels(subset["date"]),
                y=subset["views"],
                name=str(content_type).title(),
                customdata=subset[["video_count", "watch_hours", "total_engagement"]].values,
                hovertemplate=(
                    "<b>%{x}</b><br>"
                    f"{str(content_type).title()} Views: %{{y:,}}<br>"
                    "Content: %{customdata[0]:,}<br>"
                    "Watch Hours: %{customdata[1]:,.2f} h<br>"
                    "Engagement: %{customdata[2]:,}<extra></extra>"
                ),
            )
        )
    figure.update_layout(
        title="Media Performance by Upload Date",
        xaxis_title="Upload Date",
        yaxis_title="Views",
        barmode="group",
        xaxis=dict(type="category"),
        legend=dict(orientation="h", y=1.14, x=0),
        paper_bgcolor="rgba(0,0,0,0)",
        plot_bgcolor="rgba(0,0,0,0)",
    )
    return figure
